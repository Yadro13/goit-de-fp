FROM apache/spark:4.2.1-java21-python3 AS spark
FROM apache/airflow:3.4.0-python3.12

COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark

ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${JAVA_HOME}/bin:${PATH}"

USER root
RUN install -d -o 50000 -g 0 /opt/airflow/lake

USER 50000
RUN python -m pip install --no-cache-dir \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt \
    "apache-airflow==3.4.0" "apache-airflow-providers-apache-spark==6.3.4"
