FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV SPARK_JARS_DIR=/opt/spark-jars

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    curl \
    procps \
    && rm -rf /var/lib/apt/lists/*

# Spark 3.5.1 Structured Streaming Kafka baglayici JAR dosyalarini onceden indir
RUN mkdir -p ${SPARK_JARS_DIR} && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar -o ${SPARK_JARS_DIR}/spark-sql-kafka-0-10_2.12-3.5.1.jar && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar -o ${SPARK_JARS_DIR}/spark-token-provider-kafka-0-10_2.12-3.5.1.jar && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar -o ${SPARK_JARS_DIR}/kafka-clients-3.4.1.jar && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar -o ${SPARK_JARS_DIR}/commons-pool2-2.11.1.jar

WORKDIR /app

COPY services/spark_processor/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY config /app/config
COPY services/spark_processor /app/services/spark_processor

CMD ["python3", "/app/services/spark_processor/stream_processor.py"]