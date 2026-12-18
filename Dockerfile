FROM apache/airflow:2.10.5-python3.11

# Install the Airflow provider into the image and keep dbt's dependency tree in
# its own virtual environment so adapter dependencies cannot disturb Airflow.
USER root
COPY requirements-airflow.txt /requirements-airflow.txt
RUN pip install --no-cache-dir "apache-airflow==2.10.5" -r /requirements-airflow.txt \
    && python -m venv /opt/dbt-venv

COPY requirements-dbt.txt /requirements-dbt.txt
RUN /opt/dbt-venv/bin/pip install --no-cache-dir -r /requirements-dbt.txt \
    && chown -R airflow:root /opt/dbt-venv \
    && chmod -R g+rwX /opt/dbt-venv

USER airflow
