FROM flink:2.2.1-scala_2.12-java17

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-venv python3-pip curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/phase3-requirements.txt
RUN python3 -m venv /opt/pyflink \
    && /opt/pyflink/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/pyflink/bin/pip install --no-cache-dir -r /tmp/phase3-requirements.txt \
    && rm /tmp/phase3-requirements.txt

# Pin connector/runtime artifacts by URL and checksum so a fresh `compose up`
# needs no host downloads, JDK, or jar staging directory.
RUN mkdir -p /opt/phase3/jars \
    && cd /opt/phase3/jars \
    && fetch() { curl -fsSL -o "$1" "$2" && echo "$3  $1" | sha256sum -c -; } \
    && fetch iceberg-flink-runtime-2.2-1.12.0.jar \
        https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-flink-runtime-2.2/1.12.0/iceberg-flink-runtime-2.2-1.12.0.jar \
        c79bbee8792b1115c321e4be99fab3fb36db0bf8fa2bba24b481e6da14416de3 \
    && fetch iceberg-aws-bundle-1.12.0.jar \
        https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
        dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957 \
    && fetch flink-shaded-hadoop-2-uber-2.8.3-10.0.jar \
        https://repo.maven.apache.org/maven2/org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar \
        492b2a559f2a1dad3808b51d9a26a575dbb1202004c9f85f5059c520e0632127 \
    && fetch flink-sql-connector-kafka-5.1.0-2.2.jar \
        https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.2/flink-sql-connector-kafka-5.1.0-2.2.jar \
        f3db8802b23523d6dbc2142ac6c6a5fecdc99881b24d5e1db82256aa32568b6e

ENV PATH="/opt/pyflink/bin:${PATH}"
ENV PYFLINK_PYTHON=/opt/pyflink/bin/python
ENV HADOOP_CLASSPATH="/opt/phase3/jars/iceberg-flink-runtime-2.2-1.12.0.jar:/opt/phase3/jars/iceberg-aws-bundle-1.12.0.jar:/opt/phase3/jars/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar:/opt/phase3/jars/flink-sql-connector-kafka-5.1.0-2.2.jar"

USER flink
WORKDIR /opt/flink
