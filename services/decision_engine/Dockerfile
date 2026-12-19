FROM python:3.11-slim-bookworm

WORKDIR /app

COPY services/decision_engine/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY config /app/config
COPY services/decision_engine /app/services/decision_engine

CMD ["python3", "/app/services/decision_engine/engine.py"]