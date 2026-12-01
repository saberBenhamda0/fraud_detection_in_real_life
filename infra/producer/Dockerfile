FROM python:3.12.16-slim-trixie

WORKDIR /opt/app
COPY producer/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
ENV PYTHONPATH=/opt/app \
    PYTHONDONTWRITEBYTECODE=1
CMD ["python", "-m", "producer.main"]
