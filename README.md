# Adaptif trafik sinyal kontrolü

Midtown Manhattan’daki üç bağlantılı sinyal grubunda (K1, K2, K3) sabit zamanlı kontrolü eşik tabanlı kontrolle karşılaştırır. Yol geometrisi OpenStreetMap’ten alınmıştır. Araç talebi sentetiktir.

[Proje raporu ve grafikler](report/Adaptif-Trafik-Raporu.pdf) · [Eşit ağırlıklı karşılaştırma](report_results/reference/experiment_summary.md) · [18 koşu](report_results/run_details.csv) · [Deney ayarları](config/config.yaml)

## İlk çalıştırma

Docker Desktop’ta Linux konteynerlerini veya Docker Engine ile Compose v2’yi kullanın. İlk derleme imaj, paket ve Grafana eklentisi için internet gerektirir. Ağ, OSM ve kavşak dosyaları depoda hazırdır. Paketi açıp docker-compose.yml dosyasının bulunduğu proje kökünde çalıştırın.

```sh
docker compose up -d --build
docker compose ps -a
docker compose logs -f sumo-bridge
```

- Varsayılan koşu S1, adaptif kontrol ve tohum 42’dir. Her koşu 3.600 simülasyon saniyesi sürer. Gerçek süre donanıma bağlıdır. Başlangıçta Spark ilk Kafka konumunu alana kadar üretici bekler.
- [Grafana panelini açın](http://localhost:3000/d/adaptive-traffic-live). Yeni bir kurulumda yerel kullanıcı ve ilk parola `admin` değerindedir. Var olan Grafana biriminde kendi parolanızı kullanın. İlk kapalı pencere gelince K1–K3 satırları görünür.
- Panel, seçilen zaman aralığındaki en son koşuyu gösterir. Kuyruk ve bekleme çizgileri, son pencerenin uygulanan planı, merkezi karar gecikmesi ve uygulama geçmişi aynı koşuya aittir. Sabit modda plan değişimi ve gecikme boş kalır. Önceki şemadan kalan kimliksiz satırlar panel dışında tutulur.
- `schema-init` şemayı güncelleyip 0 koduyla çıkar. `sumo-bridge` sonunda `[SUMMARY_JSON]` yazar ve çıkar. Diğer servisler çalışmaya devam eder. Durdurmak için `docker compose down` kullanın. Adlandırılmış veri birimleri korunur.
- 3000, 8123, 9000 ve 9092 yerel portları boş olmalıdır. Kafka istemcileri Compose ağında `kafka:9092` adresini kullanır.

### Senaryo seçimi

PowerShell’de aşağıdaki örnek S2’yi sabit kontrolle başlatır. Aynı koşulu tekrar çalıştırmak için de bu komutu kullanabilirsiniz.

```powershell
$env:SCENARIO = "S2"
$env:CONTROL_MODE = "fixed"
$env:RANDOM_SEED = "101"
docker compose up -d --build --force-recreate decision-engine sumo-bridge
```

Bash’te eşdeğer komut şöyledir.

```sh
SCENARIO=S2 CONTROL_MODE=fixed RANDOM_SEED=101 docker compose up -d --build --force-recreate decision-engine sumo-bridge
```

Başka bir çalıştırmada `CONTROL_MODE=adaptive` seçin. Yalnız plan etkisini ölçmek için adaptif modda `ADAPTIVE_SPLIT=false` ayarlayın. Boş değer YAML ayarını kullanır. PowerShell değişkenleri açık oturumda kalır. Varsayılana dönmek için yeni terminal açabilirsiniz.

| Senaryo | Temel talep (araç/saat) | Değişiklik |
|---|---:|---|
| S1 | 750 | Normal trafik |
| S2 | 800 | 600–2.400 s arasında 2,3 kat talep |
| S3 | 850 | 900–2.700 s arasında 1,6 kat talep, yan rota ağırlığı ve K2 girişinde bir şerit kapatma |

## Deneyleri ve raporu üretme

Çoklu deney betikleri için ana makinede Python 3.11 ve PyYAML gerekir. Komutları proje kökünde kullanın. İlk üç komut Docker’ı başlatmaz.

```sh
python -m pip install -r requirements.txt
python rebuild_reference.py
python run_experiments.py --dry-run
```

- `python rebuild_reference.py` arşivdeki koşu, pencere, karar ve gecikme sayılarını denetler. Tohumları eşit ağırlıkla birleştirerek `report_results/reference/` içindeki özeti yeniler.
- `python run_experiments.py --scenario S1 --seed 42` aynı rotayla bir sabit ve bir adaptif koşu yapar. Hızlı işlev kontrolü içindir.
- `python run_experiments.py` üç senaryo × iki kontrol modu × üç tohum (42, 101, 2026) çalıştırır. Yeni dosyalar `report_results/runs/` altındaki tarihli klasöre yazılır. Her koşu için benzersiz kimlik kullanılır. Önceki tablolar ve raporlar korunur. Farklı rota özeti, eksik telemetri, yinelenen pencere veya eksik gecikme kaydı varsa deney hata verir.
- `python run_overnight.py --dry-run` ek deneylerin listesini gösterir. `python run_overnight.py --until 10:00` temel tohumlarda yalnız plan modunu, ek tohumlarda üç modu da dener. Her tohum için S1–S3 çalışır. `report_results_overnight/` ayrı tutulur. Başarılı koşular sürdürme sırasında atlanır. Başlanmış koşu bitiş saatini geçebilir. Ana deney ile ek deney aynı servisleri kullandığından aynı anda çalıştırmayın.

## Mimari

```mermaid
flowchart LR
    O[OpenStreetMap] --> N[netconvert ve rota üretimi] --> B[SUMO ve TraCI]
    B -->|traffic.raw.telemetry| K[Kafka]
    K --> S[Spark Structured Streaming]
    S -->|traffic.windowed.metrics| M[Kafka]
    M --> D[Karar servisi]
    D -->|traffic.signal.commands| C[Kafka]
    C --> B
    S -->|Pencereler| H[(ClickHouse)]
    D -->|Kararlar| H
    B -->|Uygulama ve gecikme| H
    H --> G[Grafana]
```

| Servis | İşlev |
|---|---|
| `sumo-bridge` | Her simülasyon adımında kavşak başına bir ölçüm üretir. Komutu TraCI ile uygular, devam eden fazın kalan süresini korur. |
| `kafka` | Kafka 3.7.0, ham ölçüm, pencere özeti ve komut kanallarını taşır. |
| `spark-processor` | PySpark 3.5.1 ile UTC olay zamanında 10 s genişliğinde, 5 s kayan pencereler kullanır. Gecikme payı 2 s, tetikleme 3 s’dir. |
| `decision-engine` | Her kavşak ve koşu için ayrı durum tutar. Son iki penceredeki aday aynıysa ve önceki değişiklikten 30 simülasyon saniyesi geçtiyse komut üretir. |
| `clickhouse`, `schema-init` | ClickHouse 24.8 içinde [şemayı](clickhouse/init.sql) oluşturur ve eski birimlere eksik sütunları ekler. |
| `grafana` | Grafana 11.2 ve ClickHouse veri kaynağı ile [paneli](grafana/provisioning/dashboards/traffic_dashboard.json) yükler. |

### Eşikler ve yeşil süreler

Önce HIGH, sonra MEDIUM kontrol edilir. Üç göstergeden biri eşiğe ulaşırsa ilgili seviye aday olur. Dönüşte etkin seviyenin eşikleri %15 azalır. Başlangıçta tüm kavşaklar MEDIUM kullanır.

| Plan | Kuyruk (araç) | Bekleme (s) | Doluluk | Toplam yeşil bütçesi (s) | Faz sınırı (s) |
|---|---:|---:|---:|---|---|
| LOW | Alt bölge | Alt bölge | Alt bölge | 22 + (n − 1) × 16 | 12–28 |
| MEDIUM | 4 | 15 | %7 | 28 + (n − 1) × 28 | 16–38 |
| HIGH | 12 | 42 | %16 | 34 + (n − 1) × 28 | 20–40 |

`n` yeşil faz sayısıdır. Sarı fazlar 3 s sürer. Sabit modda her yeşil faz 28 s alır. Adaptif modda `[PLAN]` toplam bütçeyi belirler. Yerel `[SPLIT]` dengelemesi son 180 simülasyon saniyesindeki şerit yüklerini kullanır. En az 45 örnek gerekir. Aynı plan içindeki güncellemede yeni dağılımın ağırlığı 0,25’tir. En büyük süre farkı 3 s altında kalırsa güncelleme yapılmaz.

### Veri ve ölçüm tanımları

- `intersection_metrics` pencerelerdeki kuyruk, araçların o andaki beklemesi, hız, doluluk ve son uygulanan planı saklar. Saatler gerçek zamana, `sim_time` simülasyona aittir. Örtüşen pencerelerin geçiş ve duruş toplamları doğrudan toplanamaz. Koşu toplamları SUMO sayacından alınır.
- `signal_plan_changes` karar servisi tarafından gönderilen komutları kaydeder. `system_latency_logs` SUMO’ya uygulanan değişiklikleri kaydeder. E2E, ilgili pencerenin son ölçümünden TraCI güncellemesine kadar geçen gerçek süredir. Yerel dengeleme bu ölçüme girmez.
- Geçiş sayısı, kavşak giriş kenarlarından ayrılmaları sayar. Bir araç birden fazla kez sayılabilir. Duruş, hızın 0,1 m/s altına indiği yeni gözlemdir. Seyahat süresi varan araçlar üzerinden hesaplanır. Ağda kalanlar için ayrıca geçen süre raporlanır.
- Kafka ACK oranı üretim onayını ölçer. Yeni deneylerde Spark kayıt sayısı, tüm kapalı pencerelerin örnek sayısını örtüşme katsayısına bölerek hesaplanır. Koşu sonunda gerçek zamanlı bir kapanış iletisi son pencereleri ilerletir. Bu ileti trafik ölçümü sayılmaz.

## Deney bulguları

Aşağıdaki değerler arşivdeki 18 koşunun yeniden hesaplanan ortalamalarıdır. Her hücrede sabit → adaptif değerler gösterilir.

| Senaryo | Bekleme (s) | Kuyruk (araç) | Seyahat (s) | Geçiş | Ortalama hız (m/s) | Duruş |
|---|---:|---:|---:|---:|---:|---:|
| S1 | 7,74 → 4,93 | 1,93 → 1,41 | 155,09 → 143,68 | 1.403 → 1.408,7 | 4,05 → 4,75 | 847 → 815,7 |
| S2 | 33,36 → 33,93 | 7,69 → 8,67 | 311,15 → 346,27 | 1.785,7 → 1.804 | 3,13 → 3,40 | 1.449 → 1.565,7 |
| S3 | 8,75 → 6,47 | 2,76 → 2,34 | 146,44 → 137,63 | 1.929 → 1.939,7 | 3,97 → 4,61 | 1.172 → 1.154,7 |

S1 ve S3’te bekleme azaldı. S2’de seyahat süresi %11,3 uzadı. Üç tohum geniş kapsamlı bir genelleme için sınırlıdır. [İlk özet](report_results/experiment_summary.md) pencereleri birlikte ortaladığı için bazı değerler farklıdır. [Yeni özet](report_results/reference/experiment_summary.md) her tohuma eşit ağırlık verir. İlk deneylerde ham Spark kayıt sayacı yoktu. Yeni akış kontrollerinin kapsamı önceki koşulara uygulanmış sayılmaz.

## Doğrulama ve sorun giderme

```sh
docker compose config --quiet
docker compose logs --tail 40 schema-init spark-processor decision-engine sumo-bridge
docker compose exec clickhouse clickhouse-client --query "SELECT run_id, scenario, control_mode, seed, uniqExact(intersection_id), count() FROM traffic_db.intersection_metrics WHERE run_id != '' GROUP BY run_id, scenario, control_mode, seed ORDER BY max(event_time) DESC LIMIT 6"
```

- Sağlıklı bir koşuda üç kavşak görünür. Panel boşsa zaman aralığını kontrol edin. Spark başlangıç günlüğünü ve `schema-init` çıkış kodunu inceleyin.
- Yerel testler için Python 3.11 ortamında `python -m pip install -r requirements-test.txt` ve `python -m unittest discover -s tests -v` çalıştırın. SUMO yürütülebilir dosyası PATH’teyse TraCI testi iki kısa simülasyon yapar. Bu testte Kafka ve ClickHouse bellek içi karşılıklarla temsil edilir.
- Başka ağ kullanırken [yapılandırmada](config/config.yaml) OSM, ağ ve üst veri için farklı dosya yolları belirleyin. `sumo_net/build_network.py` eksik dosyaları oluşturur. Üst verideki giriş/çıkışları ve sinyal gruplarını, S3 için seçilen çok şeritli yaklaşımı ve bağlantılı rotaları kontrol edin.

## Kaynaklar

Harita © [OpenStreetMap katkıda bulunanları](https://www.openstreetmap.org/copyright), ODbL. Sorgu sınırları 40,7538–40,7572° K ve 73,9745–73,9792° B. Temel bileşenler [SUMO ve TraCI](https://sumo.dlr.de/docs/TraCI.html), [Kafka](https://kafka.apache.org/), [Spark](https://spark.apache.org/), [ClickHouse](https://clickhouse.com/), [Grafana](https://grafana.com/) ve [Docker Compose](https://docs.docker.com/compose/). Python bağımlılıkları her servisin `requirements.txt` dosyasında yer alır.
