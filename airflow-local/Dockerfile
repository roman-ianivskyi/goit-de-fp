FROM apache/airflow:3.4.0

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jdk-headless procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
RUN pip install --no-cache-dir \
    pyspark \
    apache-airflow-providers-apache-spark \
    requests