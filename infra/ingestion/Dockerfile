FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir "kafka-python>=2.0.2,<3"

WORKDIR /app
COPY ingestion/ /app/

CMD ["python", "/app/producer.py"]
