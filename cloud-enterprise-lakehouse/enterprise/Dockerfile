FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY . .
RUN python -m venv /opt/etl && /opt/etl/bin/pip install -r requirements-enterprise.txt
RUN python -m venv /opt/airflow && /opt/airflow/bin/pip install 'apache-airflow==2.10.5' --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt
ENV PATH=/opt/etl/bin:$PATH PYTHONPATH=/app AIRFLOW_HOME=/app/data/airflow AIRFLOW__CORE__DAGS_FOLDER=/app/airflow/dags AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__EXECUTOR=SequentialExecutor LAKEHOUSE_ROOT=/app
CMD ["/opt/airflow/bin/airflow","standalone"]
