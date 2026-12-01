ARG SPARK_IMAGE=apache/spark:4.1.2
FROM ${SPARK_IMAGE}

USER root
COPY streaming/requirements.txt /tmp/requirements.txt
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-pip \
    && (pip3 install --no-cache-dir --break-system-packages -r /tmp/requirements.txt \
        || pip3 install --no-cache-dir -r /tmp/requirements.txt) \
    && rm -rf /var/lib/apt/lists/*
USER 185
ENV PYTHONDONTWRITEBYTECODE=1
