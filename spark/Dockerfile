FROM python:3.11-slim-bookworm

RUN apt-get update && \
    apt-get install -y default-jdk && \
    apt-get clean

ENV JAVA_HOME=/usr/lib/jvm/default-java

RUN pip install pyspark kafka-python faker

WORKDIR /app