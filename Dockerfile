FROM ubuntu:latest
LABEL authors="Helpdesk Center"

ENTRYPOINT ["top", "-b"]


FROM apache/airflow:3.4.1

USER airflow

RUN pip install --no-cache-dir \
    pandas \
    pyarrow \
    requests
