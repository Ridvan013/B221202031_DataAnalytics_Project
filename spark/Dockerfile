# Spark 3.5.7 (Scala 2.12, Java 17, Python 3) + Kafka connector + PostgreSQL JDBC
FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu

USER root

ARG SPARK_VERSION=3.5.7
ARG MAVEN=https://repo1.maven.org/maven2

# Jars needed by Structured Streaming's Kafka source and by the JDBC sink.
# They are baked into the image so that no download happens at run time.
RUN set -eux; cd /opt/spark/jars; \
    for url in \
      ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ; \
    do curl -fsSLO "$url"; done; \
    ls -l /opt/spark/jars | grep -E "kafka|pool2|postgres"

# pyspark.ml needs numpy (and pandas / pyarrow for pyspark.ml.functions)
RUN pip install --no-cache-dir numpy==1.26.4 pandas==2.2.3 pyarrow==17.0.0

WORKDIR /app
COPY log4j2.properties /opt/spark/conf/log4j2.properties
COPY common.py prepare_data.py train_model.py stream_predict.py ./

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    PATH="/opt/spark/bin:${PATH}"
