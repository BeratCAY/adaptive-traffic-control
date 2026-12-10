@echo off
echo [1/3] Docker altyapisi (Kafka, ClickHouse, Spark, Grafana) baslatiliyor...
docker compose up -d

echo [2/3] Servislerin hazir olmasi bekleniyor (12 sn)...
timeout /t 12 /nobreak > nul

echo [3/3] Grafana aciliyor ve canli kontrol servisleri baslatiliyor...
start http://localhost:3000/d/adaptive-traffic-k1-k4
start "Karar Servisi" cmd /k python src\decision_service.py
python src\kafka_producer.py
