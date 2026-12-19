
# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

📌 **In This Document:**
1. [Proje Tanımı ve Amacı](#1-proje-tanımı-ve-amacı)
2. [Geliştirme Ortamı ve Kullanılan Teknolojiler](#2-geliştirme-ortamı-ve-kullanılan-teknolojiler)
3. [Sistem Mimarisi ve Veri Akışı](#3-sistem-mimarisi-ve-veri-akışı)
4. [Veritabanı Şeması ve Veri Modeli](#4-veritabanı-şeması-ve-veri-modeli)
5. [Ön Gereksinimler ve Kurulum](#5-ön-gereksinimler-ve-kurulum)
6. [Çalıştırma Komutları ve Deney Otomasyonu](#6-çalıştırma-komutları-ve-deney-otomasyonu)
7. [Doğrulama ve Test Adımları](#7-doğrulama-ve-test-adımları)
8. [Proje Dizin Yapısı](#8-proje-dizin-yapısı)

---

## 1. Proje Tanımı ve Amacı

Geleneksel **sabit zamanlı (fixed-time)** trafik sinyalizasyon sistemleri, gün içindeki ani trafik talep dalgalanmalarına, zirve saat yoğunluklarına veya şerit kapanması gibi beklenmedik kapasite düşüşlerine dinamik olarak uyum sağlayamamaktadır. Bu durum kavşaklarda kuyruk uzamasına, bekleme sürelerinin artmasına ve koridor genelinde akış verimliliğinin düşmesine yol açar.

Bu projenin temel amacı; gerçek bir kentsel yol ağı üzerinde çalışan mikroskobik trafik simülasyonundan elde edilen anlık araç ve kavşak verilerini **yakın gerçek zamanlı (near real-time)** büyük veri boru hattı üzerinden işleyen, eşik (threshold) ve histerezis (hysteresis) kurallarına dayalı **kapalı çevrim (closed-loop) adaptif trafik sinyal kontrolü** gerçekleştiren modüler ve yeniden üretilebilir bir yazılım altyapısı sunmaktır.

### Temel Hedefler ve Kapsam
* **Gerçek Yol Ağı ve Bağlantılı Kavşaklar:** OpenStreetMap (OSM) üzerinden **Midtown Manhattan (Madison Avenue Koridoru: E 45th St – E 48th St)** bölgesine ait gerçek yol geometrisi alınarak birbirini doğrudan etkileyen ardışık 3 sinyalize kavşak (`K1`, `K2`, `K3`) modellenmiştir.
* **Katmanlı ve Ayrık Mimari:** Akış analizi katmanı (Apache Spark Structured Streaming) ile karar/kontrol katmanı (Decision Engine) birbirinden tamamen izole edilmiştir. Analiz katmanı yalnızca zaman penceresi metriklerini hesaplar; sinyal planı seçim kararları bağımsız karar servisi tarafından üretilir.
* **Kararlılık Mekanizmaları (Hysteresis & Minimum Kontrol Aralığı):** Eşik sınırlarında trafik ışıklarının sürekli plan değiştirerek kararsızlığa (oscillation) düşmesini engellemek amacıyla **%15 asimetrik eşik payı (hysteresis)**, **ardışık 2 pencere doğrulaması** ve plan değişimi sonrası **30 saniyelik minimum kontrol aralığı** uygulanmaktadır.
* **Adil Deneysel Karşılaştırma:** Sistem, aynı yol ağı, aynı rota dosyaları, aynı simülasyon süresi (3600 sn) ve aynı rastgele tohum (`seed`) değerleri altında hem **Sabit Zamanlı (`fixed`)** hem de **Eşik Tabanlı Adaptif (`adaptive`)** kontrol modlarında çalıştırılarak performans farkı bilimsel metriklerle ölçülür.

### Trafik Senaryoları
| Senaryo Kodu | Senaryo Adı | Teknik Tanım ve Simülasyon Koşulu |
| :--- | :--- | :--- |
| **S1** | Normal Trafik (Baz Senaryo) | Saatte 750 araçlık dengeli baz trafik akışının bulunduğu temel referans senaryosudur. |
| **S2** | Yüksek Yoğunluk (Talep Artışı) | Zirve saat (rush hour) etkisini modellemek üzere `600–2400.` saniyeler arasında ana arter yönünde trafik talebinin **2.3 kat** artırıldığı senaryodur. |
| **S3** | Bozulma Senaryosu (Kapasite Azalması) | `900–2700.` saniyeler arasında `K2` kavşağı girişindeki ana şeritlerden birinin trafiğe kapatıldığı (`closingLaneReroute`) ve yan yollardan yüksek araç katılımının gerçekleştiği senaryodur. |

---

## 2. Geliştirme Ortamı ve Kullanılan Teknolojiler

Tüm bileşenler platform bağımsız çalışabilmesi ve başka bir bilgisayarda tek komutla ayağa kalkabilmesi için Docker konteynerleri içinde paketlenmiştir.

| Katman | Teknoloji / Araç | Sürüm | Sistemdeki Görevi |
| :--- | :--- | :--- | :--- |
| **Harita ve Ağ Oluşturma** | OpenStreetMap + `netconvert` | OSM XML / SUMO 1.18+ | Gerçek dünya yol geometrisinin indirilmesi ve motorlu taşıt yol ağına (`.net.xml`) dönüştürülmesi |
| **Trafik Simülasyonu** | Eclipse SUMO + `TraCI` | Python 3.11 | Mikroskobik düzeyde araç hareketlerinin simülasyonu, telemetri okuma ve sinyal faz sürelerinin canlı güncellenmesi |
| **Mesaj Kuyruğu (Streaming)** | Apache Kafka (KRaft Modu) | `3.7.0` | Zookeeper gerektirmeden yüksek frekanslı telemetri, pencere metriği ve sinyal komut akışlarının yönetimi |
| **Akış İşleme (Stream Analytics)** | Apache Spark Structured Streaming | `3.5.1` (PySpark) | `10 saniyelik` kayan pencerelerde (`5 saniye` kayma adımı) kavşak bazlı trafik göstergelerinin hesaplanması |
| **Karar Motoru** | Python Decision Engine | `3.11` | Eşik aşımı, hysteresis, ardışık pencere onayı ve minimum bekleme kurallarına göre sinyal planı seçimi |
| **Zaman Serisi Veritabanı** | ClickHouse Server | `24.8` | Pencere metrikleri, sinyal değişim geçmişi ve uçtan uca (E2E) gecikme kayıtlarının analitik depolanması |
| **Görselleştirme ve İzleme** | Grafana + ClickHouse Plugin | `11.2.0` | Canlı kavşak durumları, aktif sinyal planları, kuyruk/bekleme grafikleri ve gecikme izleme paneli |
| **Orkestrasyon** | Docker & Docker Compose | Compose v2 | Tüm mikroservislerin ağ, bağımlılık ve sağlık kontrolleriyle (healthcheck) tek komutla başlatılması |

---

## 3. Sistem Mimarisi ve Veri Akışı

### Uçtan Uca Kapalı Çevrim Mimari Diyagramı

```text
+-------------------+       +------------------------+       +-----------------------+
|   OpenStreetMap   | ----> |     SUMO + TraCI       | ----> |   Apache Kafka        |
| (Gerçek Yol Ağı)  |       | (Simülasyon & Producer)|       | traffic.raw.telemetry |
+-------------------+       +------------------------+       +-----------------------+
                                       ^                                 |
                                       | (Sinyal Planı                   v
                                       |  Güncelleme)        +-----------------------+
                                       |                     |   Spark Structured    |
                                       |                     |       Streaming       |
                                       |                     | (10s Window / 5s Slide|
                                       |                     +-----------------------+
                                       |                            |          |
+-----------------------+              |                            |          v
|  Grafana Dashboard    |              |                            |  +---------------+
| (Canlı İzleme Paneli) | <------------+----------------------------+->|  ClickHouse   |
+-----------------------+              |                            |  |  (traffic_db) |
                                       |                            |  +---------------+
                                       |                            v
                            +-----------------------+        +-----------------------+
                            |    Apache Kafka       | <----- |    Decision Engine    |
                            |traffic.signal.commands|        | (Threshold+Hysteresis)|
                            +-----------------------+        +-----------------------+

```

### Veri Akışı ve Karar Döngüsü Adımları

1. **Harita ve Senaryo Hazırlığı:** `sumo-bridge` konteyneri ilk açılışta `manhattan.net.xml` dosyasını kontrol eder; mevcut değilse Overpass API üzerinden OSM verisini indirip `netconvert` ile dönüştürür ve `K1, K2, K3` kavşaklarını `network_metadata.json` dosyasına eşler. Ardından seçili senaryo (`S1/S2/S3`) ve `RANDOM_SEED` için rota dosyalarını üretir.
2. **Telemetri Üretimi (1 Hz):** Her simülasyon adımında (`1.0 sn`), `bridge.py` servisi `TraCI` aracılığıyla her kavşağın giriş kenarlarındaki duran araç sayısını (`queue_length`), ortalama bekleme süresini (`avg_wait_time`), ortalama hızı (`avg_speed`), şerit doluluk oranını (`occupancy`), kavşaktan geçen araç sayısını (`throughput`) ve yeni duraklama sayısını (`stop_count`) okuyarak `traffic.raw.telemetry` topic'ine yazar.
3. **Pencere Tabanlı Akış Analizi:** `spark-processor` servisi ham telemetri akışını `10 saniyelik` zaman pencerelerinde (`5 saniye` kayma aralığı ve `5 saniye` watermark gecikme toleransı ile) toplulaştırır. Elde edilen sonuçları hem ClickHouse `intersection_metrics` tablosuna kaydeder hem de `traffic.windowed.metrics` topic'ine yayınlar.
4. **Eşik ve Histerezis Değerlendirmesi:** `decision-engine` servisi pencere metriklerini değerlendirerek kavşak yoğunluğunu `LOW`, `MEDIUM` veya `HIGH` olarak sınıflandırır:
* Yoğunluk artarken (`LOW -> MEDIUM` veya `MEDIUM -> HIGH`) yapılandırmadaki tam eşik değerleri (`T`) kullanılır.
* Yoğunluk azalırken (`HIGH -> MEDIUM` veya `MEDIUM -> LOW`) metriklerin `T * (1 - 0.15)` sınırının altına düşmesi beklenir.
* Aday seviye **ardışık 2 pencerede** doğrulandığında ve son plan değişiminden itibaren en az **30 simülasyon saniyesi** geçtiğinde `traffic.signal.commands` topic'ine komut gönderilir.


5. **Kapalı Çevrim Sinyal Uygulaması ve Gecikme Ölçümü:** `sumo-bridge` arka plan dinleyicisi gelen komutu `TraCI` üzerinden ilgili kavşağın trafik ışığı faz programına (`PLAN_LOW`, `PLAN_MEDIUM`, `PLAN_HIGH`) anında uygular ve verinin üretildiği milisaniye ile kararın uygulandığı milisaniye arasındaki **uçtan uca gecikmeyi (E2E latency)** ClickHouse `system_latency_logs` tablosuna kaydeder.

### Sinyal Planları ve Eşik Parametreleri (`config/config.yaml`)

| Yoğunluk Seviyesi | Plan Kodu | Ana Arter Yeşil Süresi | Yan Yol Yeşil Süresi | Sarı Işık Süresi | Tetikleme Kriteri (Herhangi Biri) |
| --- | --- | --- | --- | --- | --- |
| **LOW** | `PLAN_LOW` | 25 sn | 20 sn | 3 sn | Kuyruk `< 6` araç, Bekleme `< 20.0` sn, Doluluk `< %35` |
| **MEDIUM** | `PLAN_MEDIUM` | 40 sn | 20 sn | 3 sn | Kuyruk `>= 6` araç veya Bekleme `>= 20.0` sn veya Doluluk `>= %35` |
| **HIGH** | `PLAN_HIGH` | 60 sn | 15 sn | 3 sn | Kuyruk `>= 14` araç veya Bekleme `>= 45.0` sn veya Doluluk `>= %65` |

---

## 4. Veritabanı Şeması ve Veri Modeli

Sistem açılışında `clickhouse/init.sql` betiği otomatik olarak çalışır ve `traffic_db` veritabanı altında `MergeTree` motoruna sahip 3 analitik tablo oluşturur:

```text
+----------------------------------+       +----------------------------------+
|       intersection_metrics       |       |       signal_plan_changes        |
+----------------------------------+       +----------------------------------+
| PK/Sort: scenario, control_mode, |       | PK/Sort: scenario, control_mode, |
|          seed, intersection_id,  |       |          seed, intersection_id,  |
|          window_end              |       |          event_time              |
+----------------------------------+       +----------------------------------+
| event_time       DateTime64(3)   |       | event_time       DateTime64(3)   |
| window_start     DateTime64(3)   |       | sim_time         Float32         |
| window_end       DateTime64(3)   |       | scenario         String          |
| scenario         String          |       | control_mode     String          |
| control_mode     String          |       | seed             UInt32          |
| seed             UInt32          |       | intersection_id  String          |
| intersection_id  String          |       | density_level    String          |
| queue_length     Float32         |       | previous_plan    String          |
| avg_wait_time    Float32         |       | new_plan         String          |
| avg_speed        Float32         |       | reason           String          |
| occupancy        Float32         |       +----------------------------------+
| throughput       UInt32          |
| stop_count       UInt32          |       +----------------------------------+
+----------------------------------+       |       system_latency_logs        |
                                           +----------------------------------+
                                           | PK/Sort: scenario, control_mode, |
                                           |          seed, event_time        |
                                           +----------------------------------+
                                           | event_time       DateTime64(3)   |
                                           | scenario         String          |
                                           | control_mode     String          |
                                           | seed             UInt32          |
                                           | intersection_id  String          |
                                           | e2e_latency_ms   Float32         |
                                           | records_per_sec  Float32         |
                                           +----------------------------------+

```

---

## 5. Ön Gereksinimler ve Kurulum

### Sistem ve Yazılım Gereksinimleri

Bu projeyi yerel bilgisayarınızda veya bir sunucuda çalıştırmak için aşağıdaki araçların kurulu olması yeterlidir (SUMO, Apache Kafka, Apache Spark veya ClickHouse'u yerel işletim sisteminize ayrı ayrı kurmanıza gerek yoktur):

* **Docker Engine:** Sürüm `24.0+`
* **Docker Compose:** Sürüm `v2.20+` (`docker compose` komutu aktif olmalıdır)
* **Git:** Depoyu klonlamak için
* **Python 3.10+:** Yalnızca çoklu deney otomasyon betiğini (`run_experiments.py`) ana makineden çalıştırmak isterseniz gereklidir (standart Python standart kütüphanesi dışında ek paket gerektirmez).
* **Donanım Önerisi:** En az 4 CPU çekirdeği, 8 GB RAM ve Docker imajları için ~5 GB boş disk alanı.
* **Kullanılan Ağ Portları:** `3000` (Grafana), `8123` (ClickHouse HTTP), `9000` (ClickHouse Native), `9092` (Kafka Broker) portlarının boşta olması gerekir.

### Kurulum Adımları

1. **Depoyu Bilgisayarınıza Klonlayın:**
```bash
git clone <REPO_URL>
cd adaptive-traffic-bigdata

```


2. **Ortam Değişkenlerini (`.env`) Kontrol Edin:**
Proje kök dizininde yer alan `.env` dosyası varsayılan çalışma parametrelerini içerir. İhtiyacınıza göre düzenleyebilirsiniz:
```env
CONTROL_MODE=adaptive          # fixed (Sabit Zamanlı) veya adaptive (Eşik Tabanlı Adaptif)
SCENARIO=S1                    # S1 (Normal), S2 (Yüksek Yoğunluk) veya S3 (Bozulma)
RANDOM_SEED=42                 # Deney tekrarlanabilirliği için rastgele tohum değeri
KAFKA_BROKER=kafka:9092
CLICKHOUSE_HOST=clickhouse
CLICKHOUSE_PORT=8123
CLICKHOUSE_DB=traffic_db

```


3. **Harita İndirme İsteğe Bağlı Notu:**
İlk çalıştırmada `sumo-bridge` konteyneri OpenStreetMap Overpass API üzerinden Manhattan haritasını otomatik indirir. Eğer çevrimdışı (offline) bir ortamda çalıştıracaksanız, internet erişimi olan bir ortamda bir kez çalıştırdıktan sonra oluşan `sumo_net/manhattan.net.xml` ve `sumo_net/network_metadata.json` dosyalarını depoda tutmanız yeterlidir.

---

## 6. Çalıştırma Komutları ve Deney Otomasyonu

### Tek Komutla Sistemi Başlatma (Varsayılan Senaryo)

Tüm mikroservisleri derlemek ve tek komutla ayağa kaldırmak için proje kök dizininde şu komutu çalıştırın:

```bash
docker compose up --build

```

Arka planda (detached modda) çalıştırmak için:

```bash
docker compose up -d --build

```

### Farklı Senaryo ve Kontrol Modlarıyla Çalıştırma

Kod içinde hiçbir değişiklik yapmadan ortam değişkenleriyle farklı deney modlarını başlatabilirsiniz:

* **Senaryo S2 (Zirve Saat) — Adaptif Kontrol Modu:**
```bash
SCENARIO=S2 CONTROL_MODE=adaptive RANDOM_SEED=42 docker compose up --build

```


* **Senaryo S2 (Zirve Saat) — Sabit Zamanlı (Fixed-Time) Kontrol Modu:**
```bash
SCENARIO=S2 CONTROL_MODE=fixed RANDOM_SEED=42 docker compose up --build

```


* **Senaryo S3 (Şerit Kapanması / Bozulma) — Adaptif Kontrol Modu:**
```bash
SCENARIO=S3 CONTROL_MODE=adaptive RANDOM_SEED=42 docker compose up --build

```



### Tüm Deney Matrisini Otomatik Koşturma (18 Deney & Rapor Tablosu)

`S1`, `S2` ve `S3` senaryolarını hem `fixed` hem de `adaptive` modlarda **3 farklı tohum (`42, 101, 2026`)** ile otomatik çalıştırmak ve ortalama sonuçları tablo haline getirmek için:

```bash
python3 run_experiments.py

```

Bu komut tamamlandığında `report_results/` klasörü altında iki çıktı dosyası üretilir:

* `report_results/experiment_summary.md` (Markdown formatında karşılaştırma tablosu ve yüzdesel iyileşme oranları)
* `report_results/experiment_summary.csv` (Grafik çizimi ve istatistiksel analiz için CSV çıktısı)

### Sistemi Durdurma ve Temizleme

Konteynerleri durdurmak için:

```bash
docker compose down

```

Veritabanı hacimlerini (ClickHouse ve Grafana verilerini) tamamen sıfırlamak için:

```bash
docker compose down -v

```

---

## 7. Doğrulama ve Test Adımları

Sistemin tüm bileşenlerinin eksiksiz ve hatasız çalıştığını doğrulamak için aşağıdaki 5 kontrol adımını sırasıyla uygulayabilirsiniz.

### Adım 1: Konteyner Sağlık Durumlarını Kontrol Etme

Tüm servislerin `Up` ve altyapı servislerinin `(healthy)` durumda olduğunu doğrulayın:

```bash
docker compose ps

```

Beklenen çıktı: `traffic-kafka`, `traffic-clickhouse`, `traffic-grafana`, `traffic-spark-processor`, `traffic-decision-engine` ve `traffic-sumo-bridge` servislerinin aktif çalışıyor olmasıdır.

### Adım 2: Servis Loglarını İzleme (Akış ve Sinyal Değişimi Doğrulaması)

Simülasyonun ilerlediğini ve karar motorunun eşik aşımlarında sinyal planlarını güncellediğini görmek için logları kontrol edin:

```bash
docker logs -f traffic-sumo-bridge

```

Ayrı bir terminalde karar servisinin ürettiği plan değişimlerini izleyin:

```bash
docker logs -f traffic-decision-engine

```

Beklenen log örneği:

```text
[OK] SUMO simulasyonu basladi: /app/sumo_net/generated/S2_seed42.sumocfg | Mod: adaptive
[SWITCH] t=645s | K2: PLAN_MEDIUM -> PLAN_HIGH | HIGH esigi asildi (Q=15.2, W=48.4s, Occ=0.68, factor=1.00)

```

### Adım 3: Apache Kafka Topic ve Mesaj Akışını Doğrulama

Kafka üzerinde üç ana topic'in oluştuğunu ve ham telemetri verilerinin aktığını doğrulayın:

```bash
docker exec -it traffic-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

```

Canlı akan telemetri mesajlarından örnek 5 kayıt okumak için:

```bash
docker exec -it traffic-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic traffic.raw.telemetry \
  --max-messages 5

```

### Adım 4: ClickHouse Veritabanı Kayıtlarını ve E2E Gecikmeyi Sorgulama

Spark tarafından hesaplanan pencere metriklerinin ve gecikme kayıtlarının veritabanına yazıldığını HTTP API üzerinden test edin:

```bash
curl -s "http://localhost:8123/" --data-binary "
SELECT
    scenario,
    control_mode,
    count() AS kayit_sayisi,
    round(avg(queue_length), 2) AS ort_kuyruk,
    round(avg(avg_wait_time), 2) AS ort_bekleme_sn
FROM traffic_db.intersection_metrics
GROUP BY scenario, control_mode
FORMAT PrettyCompact
"

```

Uçtan uca (E2E) sistem gecikmesini doğrulamak için:

```bash
curl -s "http://localhost:8123/" --data-binary "
SELECT
    intersection_id,
    round(avg(e2e_latency_ms), 2) AS ort_gecikme_ms,
    round(max(e2e_latency_ms), 2) AS maks_gecikme_ms
FROM traffic_db.system_latency_logs
GROUP BY intersection_id
FORMAT PrettyCompact
"

```

### Adım 5: Grafana Canlı Gösterge Panelini Doğrulama

1. Tarayıcınızda `http://localhost:3000` adresini açın.
2. Kullanıcı adı **`admin`**, şifre **`admin`** bilgileriyle giriş yapın.
3. Sol menüden **Dashboards -> Adaptive Traffic Control -> Gerçek Zamanlı Adaptif Trafik Sinyal Kontrol Paneli** sayfasına gidin.
4. Panel üzerinde `K1`, `K2`, `K3` kavşaklarının anlık kuyruk uzunluklarının, aktif sinyal planlarının (`PLAN_LOW`, `PLAN_MEDIUM`, `PLAN_HIGH`), uçtan uca gecikme göstergesinin ve kontrol değişiklikleri zaman çizelgesinin her 2 saniyede bir canlı olarak güncellendiğini doğrulayın.

---

## 8. Proje Dizin Yapısı

```text
adaptive-traffic-bigdata/
├── .env                                      # Aktif senaryo, kontrol modu, seed ve bağlantı değişkenleri
├── docker-compose.yml                        # Tüm mikroservislerin orkestrasyon tanımı
├── run_experiments.py                        # 3 senaryo x 2 mod x 3 seed otomatik deney ve rapor üretici
├── README.md                                 # Proje kurulum, çalıştırma ve doğrulama dokümantasyonu
├── config/
│   └── config.yaml                           # Harita koordinatları, Kafka topic'leri, eşik ve hysteresis ayarları
├── sumo_net/
│   ├── build_network.py                      # Overpass API üzerinden OSM harita indirici ve netconvert dönüştürücü
│   ├── generate_scenarios.py                 # S1, S2 ve S3 trafik senaryoları için rota ve bozulma üretici
│   └── generated/                            # Çalışma zamanında üretilen .rou.xml, .add.xml ve .sumocfg dosyaları
├── clickhouse/
│   └── init.sql                              # Zaman serisi, sinyal değişimi ve gecikme tablolarının şeması
├── grafana/
│   └── provisioning/
│       ├── datasources/
│       │   └── clickhouse.yml                # ClickHouse veri kaynağının otomatik yapılandırması
│       └── dashboards/
│           ├── dashboards.yml                # Dashboard sağlayıcı tanımı
│           └── traffic_dashboard.json        # Canlı izleme panelinin JSON tanımı
└── services/
    ├── sumo_bridge/
    │   ├── Dockerfile                        # SUMO + Python + TraCI konteyner tanımı
    │   ├── entrypoint.sh                     # Harita/senaryo hazırlama ve köprü başlatma betiği
    │   ├── bridge.py                         # TraCI telemetri üreticisi ve kapalı çevrim sinyal güncelleyici
    │   └── requirements.txt                  # Python bağımlılıkları
    ├── spark_processor/
    │   ├── Dockerfile                        # Java 17 + PySpark + Kafka JAR bağımlılıkları içeren imaj
    │   ├── stream_processor.py               # Sliding window tabanlı gerçek zamanlı trafik metrik hesaplayıcı
    │   └── requirements.txt                  # PySpark ve ClickHouse istemci bağımlılıkları
    └── decision_engine/
        ├── Dockerfile                        # Karar motoru konteyner tanımı
        ├── engine.py                         # Threshold + Hysteresis + Ardışık Pencere karar algoritması
        └── requirements.txt                  # Kafka ve ClickHouse istemci bağımlılıkları

```

```

```







                            