FROM python:3.10-bookworm

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl vim unzip openjdk-17-jre-headless && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# AWS CLI v2
RUN curl -fsSL "https://awscli.amazonaws.com/awscli-exe-linux-$(uname -m).zip" -o awscliv2.zip && \
    unzip -q awscliv2.zip && ./aws/install && rm -rf awscliv2.zip aws

# pyspark from PyPI bundles the full Spark runtime
COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

ENV SPARK_HOME=/usr/local/lib/python3.10/site-packages/pyspark
ENV SPARK_MAJOR_VERSION=3.5
ENV ICEBERG_VERSION=1.9.2

# Iceberg runtime
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-${SPARK_MAJOR_VERSION}_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_MAJOR_VERSION}_2.12-${ICEBERG_VERSION}.jar \
    -o ${SPARK_HOME}/jars/iceberg-spark-runtime-${SPARK_MAJOR_VERSION}_2.12-${ICEBERG_VERSION}.jar

# Iceberg AWS bundle: S3FileIO, AWS SDK v2, SigV4 signer (required by Glue REST)
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
    -o ${SPARK_HOME}/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar

# S3A for raw (non-Iceberg) files.
# hadoop-aws 3.3.4 matches pyspark 3.5.2's Hadoop; SDK 1.12.262 is what it was built against.
# (The reference also adds the Postgres JDBC jar. It is left out: the bronze extract reads
# Postgres with psycopg in the loadgen image, so Spark never connects to Postgres.)
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      -o ${SPARK_HOME}/jars/hadoop-aws-3.3.4.jar && \
    curl -fsSL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      -o ${SPARK_HOME}/jars/aws-java-sdk-bundle-1.12.262.jar

# Launcher: JupyterLab as the PySpark driver
RUN echo '#! /bin/sh' >> /bin/notebook \
 && echo 'export PYSPARK_DRIVER_PYTHON=jupyter-lab' >> /bin/notebook \
 && echo "export PYSPARK_DRIVER_PYTHON_OPTS=\"--notebook-dir=/home/iceberg/notebooks --ip='*' --IdentityProvider.token='' --port=8888 --no-browser --allow-root\"" >> /bin/notebook \
 && echo "pyspark" >> /bin/notebook \
 && chmod u+x /bin/notebook

COPY spark-defaults.conf log4j2.properties ${SPARK_HOME}/conf/
COPY .pyiceberg.yaml /root/.pyiceberg.yaml
COPY ipython-startup.py /root/.ipython/profile_default/startup/00-spark-sql.py

RUN mkdir -p /home/iceberg/notebooks
WORKDIR /home/iceberg
# Pipeline jobs are mounted at /home/iceberg/jobs; this makes their shared code
# importable as `lib` from spark-submit and from notebooks.
ENV PYTHONPATH=/home/iceberg/jobs
CMD ["/bin/notebook"]
