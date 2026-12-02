FROM python:3.12-slim

WORKDIR /app
COPY supervisor/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY supervisor/app ./app
COPY services/collector.py ./services/collector.py

ENV PYTHONUNBUFFERED=1 \
    COLLECTOR_PATH=/app/services/collector.py \
    LOG_DIR=/app/logs

EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
