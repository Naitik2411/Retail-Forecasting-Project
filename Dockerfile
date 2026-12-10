FROM apache/spark:3.5.3-python3 AS spark_runtime

FROM python:3.11-slim-bookworm AS scheduler
COPY --from=spark_runtime /opt/java/openjdk /opt/java/openjdk
COPY --from=spark_runtime /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark PYSPARK_PYTHON=python3
RUN useradd -u 185 -m spark
# numpy lets pyspark.ml load a trained (Ridge or random forest) winner in score_week.
RUN python3 -m pip install --no-cache-dir "psycopg[binary]>=3.2,<3.3" "numpy>=1.26,<2" "matplotlib>=3.8,<4"
ENV PYTHONPATH=/project:/opt/spark/python:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
WORKDIR /project
COPY app/ ./app/
COPY modeling/ ./modeling/
USER 185
ENTRYPOINT ["python3", "-m", "app.weekly_job"]

FROM python:3.12-slim AS planner
WORKDIR /project
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ ./app/
COPY config/inventory.json ./config/inventory.json
