FROM apache/airflow:3.2.2-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl libxrender1 libxext6 \
    && rm -rf /var/lib/apt/lists/*

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

COPY src /opt/airflow/src
COPY dags /opt/airflow/dags
COPY sql /opt/airflow/sql
ENV PYTHONPATH=/opt/airflow
