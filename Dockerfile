# Owner: Naitik
# Status: starter file; implementation pending.
# Package the dashboard and weekly scoring commands in one application image.
# Input: Chosen Spark/Python runtime, project code and requirements.txt.
# Output: A reproducible application image runnable with either service command.
# TODO: Pin compatible versions, verify Java for Spark scoring and keep raw data, credentials, database files and model files out of image layers.
FROM python:3.12-slim

WORKDIR /project

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ ./app/