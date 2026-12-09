\# Büyük Veri ve Çoklu Ajan Pekiştirmeli Öğrenme (MARL) Tabanlı Adaptif Trafik Sinyal Kontrolü



Yeni Bağdat Caddesi üzerindeki 4 ardışık sinyalize kavşak (`K1–K4`) için geliştirilmiş; \*\*SUMO + TraCI\*\*, \*\*Apache Kafka\*\*, \*\*Apache Spark Structured Streaming\*\*, \*\*ClickHouse\*\*, \*\*Grafana\*\* ve \*\*PyTorch MARL (MADQN, QMIX, MAPPO)\*\* bileşenlerini birleştiren uçtan uca kapalı çevrim trafik kontrol mimarisi.



\## Mimari Akış

1\. \*\*Simülasyon Ortamı (SUMO):\*\* `S1 (Normal)`, `S2 (Yüksek Talep)` ve `S3 (Şerit Kapanması)` senaryoları.

2\. \*\*Gerçek Zamanlı Veri Hattı:\*\* TraCI sensör verileri → `Kafka (traffic-raw)` → `Spark Streaming (5 sn pencereleme)` → `ClickHouse` \& `Kafka (traffic-metrics)` → `Grafana`.

3\. \*\*Kontrol Algoritmaları:\*\*

&#x20;  - \*\*Faz 1:\*\* Fixed-Time \& Threshold-Based (Hysteresis + Min. Kontrol Aralığı)

&#x20;  - \*\*Faz 3:\*\* MADQN (Bağımsız), QMIX (CTDE), MAPPO (CTDE)



\## Çalıştırma Adımları

```bash

\# 1. Büyük veri ve görselleştirme altyapısını başlat

docker compose up -d



\# 2. Spark Structured Streaming işleyicisini başlat

docker exec -it traffic-spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10\_2.12:3.5.1 /app/spark\_processor.py



\# 3. Canlı SUMO-Kafka kapalı çevrim akışını çalıştır

python src/pipeline\_runner.py



\# 4. MARL modellerini eğit ve 15 deney karşılaştırmasını üret

python src/marl\_runner.py



