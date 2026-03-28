# Multi-stage: copy Java from Temurin into Python base (no apt install needed)
FROM eclipse-temurin:17-jre AS java

FROM python:3.11-slim

# Copy Java runtime from Temurin image — avoids apt install of JDK
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Install Python dependencies
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Pre-download Spark-Kafka connector JARs so the image is self-contained
RUN python -c "\
from pyspark.sql import SparkSession; \
SparkSession.builder \
    .master('local[1]') \
    .config('spark.jars.packages', \
            'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1') \
    .getOrCreate() \
    .stop()"

WORKDIR /app
COPY app/ /app/
