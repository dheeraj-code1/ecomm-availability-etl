# Source - https://stackoverflow.com/a/79450505
# Posted by Samuel Demir, modified by community. See post 'Timeline' for change history
# Retrieved 2026-03-12, License - CC BY-SA 4.0

FROM ubuntu:22.04 AS base
MAINTAINER "demir.samuel@outlook.de"

ARG spark_version="3.4.1"
ARG delta_version="2.4.0"
ARG openjdk_version="17"
ARG python_version="3.10"
ENV workdir="/usr/src/app"
# Spark local mode uses driver heap for execution; raise if you still see Java OOM.
ENV SPARK_DRIVER_MEMORY=8g
ENV SPARK_SHUFFLE_PARTITIONS=400

# Set WorkDir
WORKDIR $workdir

RUN apt update && apt install -y openjdk-${openjdk_version}-jdk && \
    rm -rf /var/lib/apt/lists/*

# Install Spark
RUN apt update && \
    apt install -y wget && \
    wget https://archive.apache.org/dist/spark/spark-${spark_version}/spark-${spark_version}-bin-hadoop3.tgz && \
    tar xvf spark-${spark_version}-bin-hadoop3.tgz && \
    mv spark-${spark_version}-bin-hadoop3/ /opt/spark && \
    export SPARK_HOME=/opt/spark && \
    export PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin && \
    export PYSPARK_PYTHON=/usr/bin/python3 && \
    wget -P /opt/spark/jars https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar && \
    wget -P /opt/spark/jars https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.3.0/mysql-connector-j-8.3.0.jar && \
    rm spark-${spark_version}-bin-hadoop3.tgz
# Install Python in new layer to improve rebuilds with different versions
RUN \
    apt update && \
    apt install -y python${python_version} python3-pip && \
    rm -rf /var/lib/apt/lists/*

# Copy Requirements

COPY requirements.txt .

RUN pip3 install --no-cache-dir -r requirements.txt
COPY . $workdir

EXPOSE 4040
EXPOSE 18080
EXPOSE 3306



RUN pip3 install --no-cache-dir sqlalchemy mysql-connector-python
CMD ["python3","main.py"]