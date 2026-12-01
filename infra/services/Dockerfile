FROM python:3.12.16-slim-trixie

WORKDIR /opt/app
COPY services/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
ENV PYTHONPATH=/opt/app \
    PYTHONDONTWRITEBYTECODE=1
CMD ["uvicorn", "services.api:app", "--host", "0.0.0.0", "--port", "8000"]
