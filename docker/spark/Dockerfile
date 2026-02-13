# docker/spark/Dockerfile
# BACK TO STABLE: Use Spark 3.5.1 (LTS)
# This matches perfectly with hadoop-aws 3.3.4
FROM apache/spark:3.5.1

USER root

RUN apt-get update && apt-get install -y curl

WORKDIR /opt/spark/jars

# Hadoop AWS 3.3.4 + AWS SDK 1.12.262 (Golden Pair for Spark 3.5)
RUN curl -O https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    && curl -O https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# Postgres Driver
RUN curl -O https://jdbc.postgresql.org/download/postgresql-42.7.2.jar

USER spark