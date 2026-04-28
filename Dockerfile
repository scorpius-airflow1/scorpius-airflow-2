# Imagen oficial de Apache Airflow 3.2.0
# Doc oficial: https://hub.docker.com/r/apache/airflow
FROM apache/airflow:3.2.0

USER airflow

# Permite inyectar dependencias extra en build-time desde docker-compose
# (ver doc oficial: https://airflow.apache.org/docs/docker-stack/build.html)
ARG EXTRA_REQUIREMENTS=""

RUN if [ -n "$EXTRA_REQUIREMENTS" ]; then \
      pip install --no-cache-dir $EXTRA_REQUIREMENTS ; \
    fi

WORKDIR /opt/airflow
