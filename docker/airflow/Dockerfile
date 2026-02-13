# docker/airflow/Dockerfile
FROM apache/airflow:2.10.4

USER root

# 1. Install Java 17, Git, AND PROCPS (Required for Spark)
# procps provides the 'ps' command that Spark looks for
RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless git procps && \
    apt-get clean

# 2. Set JAVA_HOME - auto-detect architecture (ARM64/AMD64)
# Symlink ensures consistent path across architectures
RUN ln -s /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java-17-openjdk
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk

# 3. Download JARs for Spark + Hadoop S3 + PostgreSQL
WORKDIR /opt/airflow/jars
RUN curl -O https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    && curl -O https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    && curl -O https://jdbc.postgresql.org/download/postgresql-42.7.2.jar

USER airflow

# 4. Install Python Requirements
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt