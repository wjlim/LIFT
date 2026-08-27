FROM apache/airflow:3.1.7

# Runtime dependencies (replaces _PIP_ADDITIONAL_REQUIREMENTS)
RUN pip install --no-cache-dir \
    gspread \
    google-auth

# Copy project files into the image
COPY --chown=airflow:root config/  /opt/airflow/config/
COPY --chown=airflow:root plugins/ /opt/airflow/plugins/
COPY --chown=airflow:root dags/    /opt/airflow/dags/
COPY --chown=airflow:root bin/     /opt/airflow/bin/
COPY --chown=airflow:root features/ /opt/airflow/features/
