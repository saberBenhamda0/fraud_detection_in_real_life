ARG SPARK_IMAGE=apache/spark:4.1.2
FROM ${SPARK_IMAGE}

USER root
COPY streaming/requirements.txt /tmp/requirements.txt
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-pip \
    && (python3 -m pip install --no-cache-dir --break-system-packages -r /tmp/requirements.txt \
        || python3 -m pip install --no-cache-dir -r /tmp/requirements.txt) \
    && python3 -B -c 'import cassandra' \
    && rm -rf /var/lib/apt/lists/*
USER 185
ENV PYTHONPATH=/opt/app \
    PYTHONDONTWRITEBYTECODE=1
