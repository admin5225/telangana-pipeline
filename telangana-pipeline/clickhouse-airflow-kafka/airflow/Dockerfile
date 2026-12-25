FROM apache/airflow:2.11.2

USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow==2.11.2" \
    "apache-airflow-providers-clickhousedb==1.0.1" \
    "apache-airflow-providers-apache-kafka==1.14.0"
