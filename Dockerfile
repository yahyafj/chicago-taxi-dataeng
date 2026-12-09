FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless curl procps \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
USER airflow

RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt" \
    "apache-airflow==2.10.5" \
    "apache-airflow-providers-postgres==6.0.0" \
    "pyspark==3.5.4" \
    "boto3" \
    "jupyterlab" \
    "pandas" \
    "matplotlib"

ENV SPARK_HOME=/home/airflow/.local/lib/python3.11/site-packages/pyspark
RUN curl --fail --location --silent --show-error --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      --output "$SPARK_HOME/jars/hadoop-aws-3.3.4.jar" \
    && curl --fail --location --silent --show-error --retry 3 \
      https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      --output "$SPARK_HOME/jars/aws-java-sdk-bundle-1.12.262.jar"

ARG TARGETARCH
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-${TARGETARCH}
