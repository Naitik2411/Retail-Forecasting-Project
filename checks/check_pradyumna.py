"""Owned regression checks: extraction, coverage, reconciliation and replay state.

Run from the repository root. --extract-only requires only Python 3.10+.
Full checks require Spark 3.5.3; no Kafka broker is needed for the file-source
checkpoint test. The live broker demo is streaming/run_replay.py.
"""
from __future__ import annotations

import argparse
import json
import sys
import zipfile
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.extract_data import extract_walmart, extract_favorita, write_manifest


def check_extraction(root: Path) -> None:
    walmart, favorita = root / "m5.zip", root / "favorita.zip"
    with zipfile.ZipFile(walmart, "w") as out:
        out.writestr("folder/sales_train_evaluation.csv", "store_id,item_id,d_1\nCA_1,A,1\n")
        out.writestr("calendar.csv", "d,date\nd_1,2020-01-06\n")
        out.writestr("unused.csv", "unused\n")
    with zipfile.ZipFile(favorita, "w") as out:
        out.writestr("train.csv", "store_nbr,item_nbr,date,unit_sales\n1,A,2020-01-06,5.5\n")
        out.writestr("transactions.csv", "store_nbr,date,transactions\n1,2020-01-06,3\n")
    wm = extract_walmart(walmart, root / "raw/walmart")
    fv = extract_favorita(favorita, root / "raw/favorita")
    assert len(wm) == len(fv) == 2
    assert not (root / "raw/walmart/unused.csv").exists()
    assert extract_walmart(walmart, root / "raw/walmart") == wm
    assert extract_favorita(favorita, root / "raw/favorita") == fv
    write_manifest([walmart, favorita], wm + fv, root / "source_manifest.json")
    manifest = json.loads((root / "source_manifest.json").read_text())
    assert len(manifest["files"]) == 4 and all(len(f["sha256"]) == 64 for f in manifest["files"])
    original = wm[0].read_bytes()
    with zipfile.ZipFile(walmart, "w") as out:
        out.writestr("sales_train_evaluation.csv", "store_id,item_id,d_1\nCA_1,A,9\n")
        out.writestr("calendar.csv", "d,date\nd_1,2020-01-06\n")
    try:
        extract_walmart(walmart, root / "raw/walmart")
    except FileExistsError:
        pass
    else:
        raise AssertionError("Different existing source must not be overwritten")
    assert wm[0].read_bytes() == original
    invalid = root / "invalid.zip"
    with zipfile.ZipFile(invalid, "w") as out:
        out.writestr("train.csv", "store_nbr,family,date,sales\n1,A,2020-01-06,5\n")
    try:
        extract_favorita(invalid, root / "wrong")
    except ValueError:
        pass
    else:
        raise AssertionError("Wrong Favorita competition schema must be rejected")
    try:
        import py7zr
    except ImportError:
        print("SKIP nested 7z fixture: install py7zr>=1,<2 to exercise it")
    else:
        nested_csv = root / "train.csv"
        nested_csv.write_text("store_nbr,item_nbr,date,unit_sales\n1,B,2020-01-06,-1.5\n")
        nested_archive = root / "train.csv.7z"
        with py7zr.SevenZipFile(nested_archive, "w") as out:
            out.write(nested_csv, arcname="train.csv")
        nested_zip = root / "nested.zip"
        with zipfile.ZipFile(nested_zip, "w") as out:
            out.write(nested_archive, arcname="train.csv.7z")
        [extracted] = extract_favorita(nested_zip, root / "nested-raw")
        assert extracted.read_bytes() == nested_csv.read_bytes()
        print("PASS nested 7z extraction")
    print("PASS extraction, retry, manifest and schema rejection")


def check_spark(root: Path) -> None:
    from pyspark.sql import SparkSession, functions as F
    from prepare import weekly_sales
    from scripts.store_coverage import build_store_days, build_store_weeks, build_item_activity
    from checks.check_real_data import audit_weekly_keys, compare_weekly_keys, reconcile_week
    from streaming.replay_sales import build_events, EVENT_COLUMNS
    from streaming.aggregate_sales import decode_sales_events, start_weekly_replay, weekly_totals, compare_replay_totals

    spark = SparkSession.builder.appName("pradyumna-regression-check").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.ansi.enabled", True)
    try:
        monday = date(2020, 1, 6)
        dates = [monday + timedelta(days=i) for i in range(21)]
        calendar = spark.createDataFrame([(d,) for d in dates], ["date"])
        # Week one: item A introduced Monday; fractional sale and return.
        # Week two: no item sales at all, but positive transaction counts every day.
        # Week three: item B appears Friday; other days have unknown reporting.
        daily = spark.createDataFrame([
            ("1", "A", dates[0], "5.5"), ("1", "A", dates[0], "-1.0"),
            ("1", "A", dates[6], "0"), ("1", "B", dates[18], "2"),
            ("1", "B", dates[20], "3"),
        ], ["store_id", "item_id", "date", "units"])
        tx = spark.createDataFrame([("1", d, 1) for d in dates[:14]],
                                   ["store_nbr", "date", "transactions"])
        store_days = build_store_days(daily, calendar, "favorita", tx)
        weeks = build_store_weeks(store_days)
        covered = {r.week_start: r.covered_days for r in weeks.collect()}
        assert covered == {dates[0]: 7, dates[7]: 7, dates[14]: 2}
        activity = build_item_activity(daily, weeks, "favorita")
        flags = {(r.item_id, r.week_start): r.item_active for r in activity.collect()}
        assert flags[("A", dates[0])] is False and flags[("A", dates[7])] is True
        assert flags.get(("B", dates[7]), False) is False and flags[("B", dates[14])] is False
        # M5 explicit zero rows are observed coverage, not unknown.
        m5 = spark.createDataFrame([("CA_1", "A", d, "0") for d in dates[:7]], daily.schema)
        assert build_store_weeks(build_store_days(m5, calendar, "walmart")).first().covered_days == 7
        m5 = spark.createDataFrame([
            ("CA_1", item, d, "1" if item == "A" and d == dates[8] else "0")
            for item in ("A", "B") for d in dates
        ], daily.schema)
        m5_weeks = build_store_weeks(build_store_days(m5, calendar, "walmart"))
        active = build_item_activity(m5, m5_weeks, "walmart").filter("item_active")
        assert {(r.item_id, r.week_start) for r in active.collect()} == {("A", dates[14])}
        complete = weekly_sales(m5, "walmart")
        assert tuple(compare_weekly_keys(m5, complete, "walmart", dates[0], dates[14]).first()) == (0, 0)
        damaged = complete.filter(F.col("week_start") != dates[7]).unionByName(
            complete.limit(1).withColumn("item_id", F.lit("unexpected")))
        assert tuple(compare_weekly_keys(m5, damaged, "walmart", dates[0], dates[14]).first()) == (2, 1)
        print("PASS daily/weekly coverage and no future item introduction")

        batch = weekly_sales(daily, "favorita")
        summary = audit_weekly_keys(batch).first()
        assert summary.duplicate_keys == summary.invalid_week_starts == summary.null_quantities == 0
        assert summary.min_week_start == dates[0] and summary.max_week_start == dates[14]
        assert reconcile_week(daily, batch, retailer="favorita", store_id="1", item_id="A", week_start=monday).first().match
        changed = batch.withColumn("weekly_units", F.col("weekly_units") + F.lit(Decimal("0.000001")))
        mismatch = reconcile_week(daily, changed, retailer="favorita", store_id="1", item_id="A",
                                  week_start=monday).first()
        assert mismatch.difference == Decimal("-0.000001") and not mismatch.match
        events = build_events(daily, retailer="favorita", store_id="1", week_start=monday)
        assert events.count() == 2
        assert events.filter(F.col("business_date") == monday).first().units == Decimal("4.5")
        assert {r.event_id for r in events.collect()} == {r.event_id for r in build_events(daily, retailer="favorita", store_id="1", week_start=monday).collect()}
        payload = events.select(F.to_json(F.struct(*EVENT_COLUMNS)).alias("value"))
        assert decode_sales_events(payload).count() == 2
        assert sum((r.units for r in decode_sales_events(payload).collect()), Decimal(0)) == Decimal("4.5")
        invalid = spark.createDataFrame([('{"event_id":"bad","retailer":"favorita","store_id":"1","item_id":"A","business_date":"2020-01-06","units":1}',)], ["value"])
        try:
            decode_sales_events(invalid).collect()
        except Exception:
            pass
        else:
            raise AssertionError("Invalid event ID must fail")
        print("PASS batch reconciliation and event schema")

        # Test real Structured Streaming checkpoint state without Kafka.
        # A new input file with the same IDs represents the second replay.
        folder = root / "messages"
        folder.mkdir()
        lines = "\n".join(r.value for r in payload.collect()) + "\n"
        # Text source yields the same value column as the Kafka source.
        (folder / "first.txt").write_text(lines)
        for attempt in (1, 2):
            if attempt == 2:
                (folder / "second.txt").write_text(lines)
            stream = decode_sales_events(spark.readStream.format("text").load(str(folder)))
            query = start_weekly_replay(stream, root / "checkpoint", root / "events")
            query.awaitTermination()
            stored = spark.read.parquet(str(root / "events"))
            assert stored.count() == 2
            actual = weekly_totals(stored)
            expected = batch.filter(F.col("week_start") == monday)
            comparison = compare_replay_totals(actual, expected)
            assert comparison.count() == 1 and comparison.first().match
        assert not compare_replay_totals(actual.limit(0), expected).first().match
        print("PASS checkpoint restart, duplicate replay and missing-key detection")
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--extract-only", action="store_true")
    args = parser.parse_args()
    with TemporaryDirectory() as temp:
        root = Path(temp)
        check_extraction(root)
        if not args.extract_only:
            check_spark(root)
    print("All requested checks passed")


if __name__ == "__main__":
    main()
