FROM apache/airflow:3.4.1-python3.12

USER root
# The base image lacks `which`, which Java's certificate setup needs
RUN printf '#!/bin/sh\ncommand -v "$1"\n' > /usr/local/bin/which \
 && chmod +x /usr/local/bin/which \
 && apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless ca-certificates-java procps \
 && update-ca-certificates -f \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

# Stop the build here if Java has no trusted certificates
RUN keytool -list -cacerts -storepass changeit | grep -c trustedCertEntry

USER airflow
RUN pip install --no-cache-dir "apache-airflow==3.4.1" \
    pyspark==4.1.0 delta-spark==4.1.0 confluent-kafka pytest

# Download the Delta and Kafka jars at build time, not on every run
RUN python -c "from delta import configure_spark_with_delta_pip as c; \
from pyspark.sql import SparkSession as S; \
c(S.builder.master('local[1]').config('spark.jars.ivy','/home/airflow/.ivy'), \
extra_packages=['org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0']).getOrCreate().stop()" \
 && chmod -R g+rwX /home/airflow/.ivy