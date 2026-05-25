FROM apache/spark:3.5.1

USER root

RUN mkdir -p /home/spark/.ivy2/cache /home/spark/.ivy2/jars && \
    chown -R spark:spark /home/spark

RUN pip install --no-cache-dir \
    delta-spark==3.1.0 \
    kafka-python \
    boto3 \
    great_expectations \
    psycopg2-binary

USER spark
