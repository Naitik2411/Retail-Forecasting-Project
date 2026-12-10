FROM apache/spark:3.5.3-python3 AS scheduler
USER root
RUN python3 -m pip install --no-cache-dir "psycopg[binary]>=3.2,<3.3"
ENV PYTHONPATH=/project:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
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
