# Spark 3.5.6 + коннектор Kafka (jar'ы запечены в образ, чтобы не тянуть --packages на каждом старте)
# + psycopg2 для идемпотентной записи в PostgreSQL из foreachBatch.
FROM spark:3.5.6-scala2.12-java17-python3-ubuntu
USER root
ARG MVN=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars \
 && curl -fsSLO $MVN/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.6/spark-sql-kafka-0-10_2.12-3.5.6.jar \
 && curl -fsSLO $MVN/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.6/spark-token-provider-kafka-0-10_2.12-3.5.6.jar \
 && curl -fsSLO $MVN/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && curl -fsSLO $MVN/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
 && python3 -m pip install --no-cache-dir psycopg2-binary==2.9.10
USER spark
