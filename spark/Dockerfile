# Base : image Spark locale avec PySpark 3.5.5 / Python 3.8 / Java 11
# (equivalent a apache/spark:*-python3, deja presente sur la machine).
# Sur une machine vierge : docker pull apache/spark:3.5.3-scala2.12-java11-python3
# puis : docker tag apache/spark:3.5.3-scala2.12-java11-python3 architecturededoonnees-spark-master:latest
FROM architecturededoonnees-spark-master:latest

USER root

# --- jars Spark / Delta / Kafka / S3 / JDBC ---
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

ARG DELTA_VERSION=3.2.0
ARG KAFKA_CONNECTOR_VERSION=3.5.0
ARG KAFKA_CLIENTS_VERSION=3.4.0
ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.367
ARG POSTGRES_JDBC_VERSION=42.7.3

RUN mkdir -p /opt/jars && cd /opt/jars && \
    curl -fsSL -o delta-spark_2.12-${DELTA_VERSION}.jar \
      https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar && \
    curl -fsSL -o delta-storage-${DELTA_VERSION}.jar \
      https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar && \
    curl -fsSL -o spark-sql-kafka-0-10_2.12-${KAFKA_CONNECTOR_VERSION}.jar \
      https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/${KAFKA_CONNECTOR_VERSION}/spark-sql-kafka-0-10_2.12-${KAFKA_CONNECTOR_VERSION}.jar && \
    curl -fsSL -o kafka-clients-${KAFKA_CLIENTS_VERSION}.jar \
      https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar && \
    curl -fsSL -o spark-token-provider-kafka-0-10_2.12-${KAFKA_CONNECTOR_VERSION}.jar \
      https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${KAFKA_CONNECTOR_VERSION}/spark-token-provider-kafka-0-10_2.12-${KAFKA_CONNECTOR_VERSION}.jar && \
    curl -fsSL -o commons-pool2-2.12.0.jar \
      https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar && \
    curl -fsSL -o hadoop-aws-${HADOOP_VERSION}.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar && \
    curl -fsSL -o aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar && \
    curl -fsSL -o postgresql-${POSTGRES_JDBC_VERSION}.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar

# spark-submit charge automatiquement les jars presents dans $SPARK_HOME/jars
RUN cp /opt/jars/*.jar $SPARK_HOME/jars/

# --- dependances Python (Python 3.8 -> versions compatibles) ---
RUN pip install --no-cache-dir \
      "delta-spark==3.2.0" \
      "mlflow==2.16.2" \
      "boto3==1.34.46" \
      "openlineage-python==1.23.0" ; \
    pip install --no-cache-dir "great_expectations==1.3.9" \
      || pip install --no-cache-dir "great_expectations==0.18.21" \
      || echo "[warn] great_expectations non installe - fallback assertions Spark"

WORKDIR /opt/aml
COPY jobs /opt/aml/jobs

USER spark
