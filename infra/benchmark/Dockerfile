FROM python:3.12.16-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64

WORKDIR /opt/paytanja
COPY producer/requirements.txt producer/requirements.txt
COPY benchmark/requirements.txt benchmark/requirements.txt
RUN pip install --no-cache-dir --only-binary=:all: -r benchmark/requirements.txt \
    && install -d -o 10001 -g 10001 /var/lib/paytanja /exports

COPY benchmark/__init__.py benchmark/monitor.py benchmark/monitor_store.py benchmark/metrics.py benchmark/

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
USER 10001:10001
ENTRYPOINT ["python", "-m", "benchmark.monitor"]
CMD ["--help"]
