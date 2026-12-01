ARG AIRFLOW_IMAGE=apache/airflow:2.10.4
# Docker CLI copied from the official image (arch-safe). Airflow uses it to `docker exec` into spark-master.
FROM docker:27.5.1-cli AS dockercli

FROM ${AIRFLOW_IMAGE}
COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker
