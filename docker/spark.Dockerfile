FROM python:3.11-slim-bookworm
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==4.0.1 pymongo==4.11.3 numpy==2.2.6
# Bake the connector and its transitive dependencies into the runtime classpath.
RUN printf 'print("Kafka connector resolved")\n' > /tmp/resolve.py \
    && spark-submit --conf spark.jars.ivy=/tmp/spark-ivy \
       --repositories https://repo.maven.apache.org/maven2 \
       --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 /tmp/resolve.py \
    && cp /tmp/spark-ivy/jars/*.jar "$(python -c 'import pathlib,pyspark;print(pathlib.Path(pyspark.__file__).parent/"jars")')/" \
    && rm -rf /tmp/spark-ivy /tmp/resolve.py
COPY app/ ./
ENV PYTHONUNBUFFERED=1 SPARK_LOCAL_IP=127.0.0.1
CMD ["spark-submit", "--master", "local[2]", "--driver-memory", "1g", "stream.py"]
