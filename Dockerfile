FROM apache/airflow:2.10.4

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jre-headless curl && \
    curl -L https://postgresql.org -o /opt/spark-porstgresql.jar && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir pyspark requests pandas psycopg2-binary