# Adaptif trafik sinyal kontrolü

Midtown Manhattan’daki üç bağlantılı sinyal grubunda (K1, K2, K3) sabit zamanlı kontrolü eşik tabanlı kontrolle karşılaştırır. Yol geometrisi OpenStreetMap’ten alınmıştır. Araç talebi sentetiktir.

[Proje raporu](report/Adaptif-Trafik-Raporu.pdf) · [Etkileşimli analiz](report/Deney-Analizi.html) · [Karşılaştırma](report_results/current/experiment_summary.md) · [18 koşu](report_results/current/run_details.csv) · [Ayarlar](config/config.yaml)

**S2 zirve saatinde** 28 saniyelik sabit yeşile kıyasla seyahat süresi %38,6 kısaldı, toplam duruş sayısı %24,1 arttı. Sonuçları Docker olmadan incelemek için depoyu indirip `report/Deney-Analizi.html` dosyasını tarayıcıda açın. Haritada kavşak, üst menüde senaryo ve tohum seçilebilir. Grafik ve tablo arşivlenmiş ölçümleri kullanır.

## İlk çalıştırma

Docker Desktop’ta Linux konteynerlerini veya Docker Engine ile Compose v2’yi kullanın. İlk derleme imaj, paket ve Grafana eklentisi için internet gerektirir. Ağ, OSM ve kavşak dosyaları depoda hazırdır. Paketi açıp docker-compose.yml dosyasının bulunduğu proje kökünde çalıştırın.

```sh
docker compose up -d --build
docker compose ps -a
docker compose logs -f sumo-bridge
```

- Varsayılan koşu S1, adaptif kontrol ve tohum 42’dir. Her koşu 3.600 simülasyon saniyesi sürer. Gerçek süre donanıma bağlıdır. Başlangıçta Spark ilk Kafka konumunu alana kadar üretici bekler.
- [Grafana panelini açın](http://localhost:3000/d/adaptive-traffic-live). Yeni bir kurulumda yerel kullanıcı ve ilk parola `admin` değerindedir. Var olan Grafana biriminde kendi parolanızı kullanın. İlk kapalı pencere gelince K1–K3 satırları görünür.
- Panel, seçilen zaman aralığındaki en son koşuyu gösterir. Kuyruk ve bekleme çizgileri, son pencerenin uygulanan planı, merkezi karar gecikmesi ve uygulama geçmişi aynı koşuya aittir. Sabit modda plan değişimi ve gecikme boş kalır. En alttaki tablo zaman filtresinden bağımsız olarak sabit planla başlayan son 12 koşuyu gösterir. Önceki şemadan kalan kimliksiz satırlar panel dışında tutulur.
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

## Sunum provası

Aşağıdaki komutları proje kökünde, varsayılan ayarlarla yeni bir terminalde çalıştırın. İlk komut Python 3.11 için gerekli PyYAML paketini kurar. Docker Desktop açık olmalıdır. Birden fazla deney aynı anda çalıştırılmamalıdır.

```sh
python -m pip install -r requirements.txt
docker compose up -d --build
docker compose logs -f sumo-bridge
```

1. [Canlı paneli](http://localhost:3000/d/adaptive-traffic-live) açın. SUMO her saniye üç ölçüm yayınlar. İlk 60 simülasyon saniyesi dolduğunda K1, K2 ve K3 aynı sabit planla görünür. Panel ilk kez veri almadan önce Spark’ın başlamasını bekleyin.
2. Karar servisinin orta plana geçişini ve sonraki plan değişikliklerini gösterin. Plan tablosundaki zaman damgası komutun uygulandığı anı, üstteki durum tablosu son kapanan pencereyi gösterir. Yeni plan bir sonraki pencerede görünür.
3. SUMO günlüğünde `[SUMMARY_JSON]` göründükten ve servis başarıyla çıktıktan sonra `python check_demo.py --compare` çalıştırın. Komut yalnızca son koşuyu okur. Veritabanı geçmişini değiştirmez. Satır sayısını, kavşakları, karar ve uygulama kayıtlarını, duruş ve geçiş toplamlarını, Grafana sağlık yanıtını ve arşivdeki trafik sonuçlarını denetler.
4. Ekrana yazılan bağlantıyı açın. Sabit zaman aralığı sayesinde gösterim daha sonra da izlenebilir. Süreçlerin gerçek çalışma hızı ve gecikmeleri donanıma göre değişebilir. Özel tohum veya farklı yeşil süresi seçtiyseniz `--compare` seçeneğini kaldırın.
5. Sabit ve adaptif modu yan yana göstermek için `report/Deney-Analizi.html` dosyasını açın. S2, tohum 42 ve K1’i seçin. 10–40. dakikalar arasındaki kuyruk ve bekleme eğrilerini karşılaştırın. Ardından tüm tohumları seçip varış ve duruş değişimlerini birlikte yorumlayın.

### S2’yi canlı göstermek için

Ana hizmetler çalışıyorken yeni bir PowerShell oturumunda aşağıdaki komutları uygulayın. `STEP_DELAY_SEC` değeri gösterim için eklenen beklemeyi kaldırır. Simülasyon yine 3.600 saniyedir.

```powershell
$env:SCENARIO = "S2"
$env:CONTROL_MODE = "adaptive"
$env:RANDOM_SEED = "42"
$env:STEP_DELAY_SEC = "0"
docker compose up -d --build --force-recreate decision-engine sumo-bridge
docker compose wait sumo-bridge
python check_demo.py --compare
```

S2, adaptif mod ve 42 tohumu için beklenen sonuç 10.800 kayıt, 180 pencere, 8 merkezi uygulama, 1.294 varış ve 166,22 saniye ortalama seyahattir. Bu değerler tek bir koşuya aittir. Üç tohumun ortalaması 191,08 saniyedir.

### Sunumda açıklanması gereken noktalar

- **Neden daha fazla duruş var?** Daha fazla araç yolculuğunu tamamladı. Duruş sayacı aynı aracın farklı duruşlarını da sayar. S2’de toplam duruş artarken ortalama bekleme düştü. Toplam duruş sayısı tek başına duruşların ne kadar sürdüğünü göstermez.
- **Daha kısa sabit yeşil de işe yarıyor mu?** Evet. Ek 11 saniye deneyi, sabit plan seçiminin etkisini gösteriyor. Merkezi kararların katkısını ayrıca incelemek için `ADAPTIVE_SPLIT=false` ile yerel süre dengelemesini kapatabilirsiniz.
- **Gecikme nasıl ölçülüyor?** Pencerenin son ölçümü ile TraCI güncellemesi arasındaki gerçek süre kullanılır. İlk ölçümden pencerenin kapanışına kadar geçen süre ve devam eden fazın bitişi bu sayıya girmez.
- **Kayıp olmadığını nasıl anlıyoruz?** Her koşuda üç kavşak için 3.600’er kayıt beklenir. Kafka onaylarını, Spark’ın her tam pencerede işlediği adımları ve ClickHouse kayıtlarını karşılaştırırız. Bu kontrol denenen koşular için geçerlidir.

## Deneyleri ve raporu üretme

Python 3.11 ile proje kökünde çalışın. İlk iki komut yalnızca Python standart kütüphanesini kullanır. Son komut Docker üzerinde 18 koşu başlatır. Başlamadan önce açık SUMO gösteriminin bitmesini bekleyin.

```sh
python verify_results.py
python build_dashboard.py
python -m pip install -r requirements.txt
python run_experiments.py --dry-run
python run_experiments.py
```

- `python run_experiments.py --scenario S2 --seed 42 101 2026` yalnızca S2’yi çalıştırır. `--fixed-green 11` eklenirse her iki mod da 11 saniye ile başlar. İki mod aynı rotaları ve tohumları kullanır.
- Her deney `report_results/runs/` altında tarihli bir klasöre yazılır. Yarım kalan bir deneyi aynı komuta `--resume KLASÖR` ekleyerek sürdürün. KLASÖR yerine başlangıçta yazdırılan yolu kullanın. Koşu kimliğiyle ClickHouse kayıtları tekrar kontrol edilir. Önceki kayıtları ve Docker veri birimlerini koruyun.
- `python verify_results.py KLASÖR` rota özetlerini, araç sayılarını, ölçümleri, karar ve uygulamaları, gecikmeleri ve rapor yüzdelerini denetler. `python build_dashboard.py KLASÖR --output analiz.html` çevrimdışı ekran oluşturur. Klasör verilmezse iki komut da `report_results/current` kullanır.
- `python run_overnight.py --dry-run` ek deneyleri listeler. `python run_overnight.py --until 10:00` temel tohumlarda yalnız merkezi planı, ek tohumlarda üç kontrol biçimini dener. Aynı ayarlarda tamamlanan ek koşular atlanır. Ana deney sürerken ek betik bekler. Başlamış bir koşu bitiş saatini geçebilir.
- `python rebuild_reference.py` önceki sürümün [tarihsel özetini](report_results/reference/experiment_summary.md) günceller. Önceki sürümde gerçek zamana bağlı kayan pencereler kullanılıyordu. Güncel ölçümler ayrı tutulur.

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
| `spark-processor` | PySpark 3.5.1 ile 60 simülasyon saniyelik örtüşmeyen pencereler oluşturur. Tetikleme aralığı 500 ms’dir. |
| `decision-engine` | Her kavşak ve koşu için ayrı durum tutar. Son iki penceredeki aday aynıysa ve önceki değişiklikten 30 simülasyon saniyesi geçtiyse komut üretir. |
| `clickhouse`, `schema-init` | ClickHouse 24.8 içinde [şemayı](clickhouse/init.sql) oluşturur ve eski birimlere eksik sütunları ekler. |
| `grafana` | Grafana 11.2 ve ClickHouse veri kaynağı ile [paneli](grafana/provisioning/dashboards/traffic_dashboard.json) yükler. |

### Eşikler ve yeşil süreler

Önce HIGH, sonra MEDIUM kontrol edilir. Üç göstergeden biri eşiğe ulaşırsa ilgili seviye aday olur. Dönüşte etkin seviyenin eşikleri %15 azalır. İlk 60 saniyede iki mod aynı sabit planı kullanır. İlk pencerenin sonunda adaptif mod MEDIUM ile başlar.

| Plan | Kuyruk (araç) | Bekleme (s) | Doluluk | Faz başına yeşil (s) | Faz sınırı (s) |
|---|---:|---:|---:|---:|---:|
| LOW | Alt bölge | Alt bölge | Alt bölge | 8 | 5–20 |
| MEDIUM | 4 | 15 | %7 | 11 | 6–28 |
| HIGH | 12 | 42 | %16 | 15 | 8–36 |

Sabit modda yeşil 28 s, her iki modda sarı 3 s sürer. Toplam yeşil süre, faz sayısı ile tablodaki sürenin çarpımıdır. Yerel dengeleme son 120 simülasyon saniyesinde en az 30 örnekle şerit yükünü hesaplar. Aynı planda yeni dağılımın ağırlığı %50’dir. En büyük fark 2 saniyeden küçükse süreler korunur.

### Veri ve ölçüm tanımları

- Her simülasyon saniyesinde üç ölçüm üretilir. Spark tam pencereyi yayınlar. Köprü bir sonraki pencereye geçmeden önce her kavşak için koruma veya değiştirme yanıtını bekler. 50 saniyelik zaman aşımı deneyi hata ile durdurur. `STEP_DELAY_SEC` gösterim hızını ayarlar. Deneylerde ek bekleme sıfırdır.
- `intersection_metrics` her kavşağın kuyruk, anlık bekleme, hız, doluluk ve uygulanan planını içerir. `sim_time` simülasyon saatidir. `signal_plan_changes` merkezi değişiklik kararlarını, `system_latency_logs` uygulamaları içerir. Uçtan uca gecikme son ölçümden TraCI güncellemesine kadar geçen gerçek zamandır. Yerel süre değişimleri bu ölçüme girmez.
- Geçiş, kavşak giriş kenarlarından ayrılmayı sayar. Duruş, 0,1 m/s altında yeni bir gözlemdir. Aynı araç birden çok defa sayılabilir. Seyahat süresi varan araçlar üzerinden hesaplanır. Kalan araçların o ana kadarki süreleri ayrıca raporlanır.
- 18 koşuda 194.400 Kafka onayı ve Spark tarafından işlenen 194.400 ölçüm, 3.240 kavşak penceresi ve 71 plan uygulaması doğrulandı. Koşu başına 180 pencere ve 10.800 ölçüm vardır.

## Deney bulguları

42, 101 ve 2026 tohumlarının eşit ağırlıklı ortalamaları aşağıda sabit → adaptif sırasıyla gösterilir.

| Senaryo | Bekleme (s) | Kuyruk (araç) | Seyahat (s) | Geçiş | Hız (m/s) | Duruş |
|---|---:|---:|---:|---:|---:|---:|
| S1 | 7,95 → 1,62 | 1,99 → 0,64 | 155,09 → 129,88 | 1.403 → 1.410,3 | 4,20 → 5,87 | 847 → 828 |
| S2 | 33,44 → 2,79 | 7,84 → 2,04 | 311,15 → 191,08 | 1.785,7 → 2.553 | 3,16 → 5,12 | 1.449 → 1.798,7 |
| S3 | 8,97 → 1,90 | 2,81 → 1,05 | 146,44 → 120,40 | 1.929 → 1.962 | 4,06 → 5,77 | 1.172 → 1.229,7 |

S2’de varış sayısı koşu başına 945,7’den 1.305,7’ye çıktı. SUMO’nun sıkışan araçları taşıma sayısı 74,3’ten sıfıra indi. Duruş sayısı S2’de %24,1 ve S3’te %4,9 arttı.

**Sabit plan seçimi sonucu etkiliyor.** Ayrı bir SUMO kontrolünde aynı S2 rotalarında baştan sona 11 saniyelik sabit yeşille seyahat süreleri sırasıyla 186,13, 213,34 ve 222,68 saniyeydi. Ortalama 207,38 saniye. Ana deneyin adaptif ortalaması bu değerden %7,9 düşük. Tohum 101’de kısa sabit plan 0,12 saniye önde. Bu ek kontrol Kafka ve Spark ölçümlerine dâhil edilmedi. Başlangıç yeşili de değiştiğinden adaptif kararın tek başına etkisi ayrıştırılamaz. Üç tohumdan elde edilen sonuçlar başka ağlara genellenemez.

## Doğrulama ve sorun giderme

```sh
docker compose config --quiet
docker compose logs --tail 40 schema-init spark-processor decision-engine sumo-bridge
docker compose exec clickhouse clickhouse-client --query "SELECT run_id, scenario, control_mode, seed, uniqExact(intersection_id), count() FROM traffic_db.intersection_metrics WHERE run_id != '' GROUP BY run_id, scenario, control_mode, seed ORDER BY max(event_time) DESC LIMIT 6"
```

- Sağlıklı bir koşuda üç kavşak görünür. Panel boşsa zaman aralığını kontrol edin. Spark başlangıç günlüğünü ve `schema-init` çıkış kodunu inceleyin.
- Yerel testler için Python 3.11 ortamında `python -m pip install -r requirements-test.txt` ve `python -m unittest discover -s tests -v` çalıştırın. SUMO yürütülebilir dosyası PATH’teyse TraCI testi iki kısa simülasyon yapar. Bu testte Kafka ve ClickHouse bellek içi karşılıklarla temsil edilir.
- Başka ağ kullanırken [yapılandırmada](config/config.yaml) OSM, ağ ve üst veri için farklı dosya yolları belirleyin. `sumo_net/build_network.py` eksik dosyaları oluşturur. Üst verideki giriş/çıkışları ve sinyal gruplarını, S3 için seçilen çok şeritli yaklaşımı ve bağlantılı rotaları kontrol edin.

## Ek araçlar ve geliştirmeler

Temel mimariyi ve 18 koşuluk arşiv sonuçlarını koruyarak aşağıdaki isteğe bağlı bileşenler eklenmiştir:

- **Kafka / Spark DLQ ve sağlık takibi:** [config/config.yaml](config/config.yaml) içinde `traffic.dlq` topic’i tanımlanmıştır. `spark-processor` ve `decision-engine`, bozuk veya eksik alanlı mesajlarda durmak yerine kaydı `traffic.dlq` topic’ine yönlendirir ve `[DLQ]` / `[HEALTH]` sayaçlarını günlüğe yazar.
- **Grafana sistem kartları:** [Canlı panel](grafana/provisioning/dashboards/traffic_dashboard.json) sağ sütunda ortalama karar gecikmesinin yanında **İşlenen kayıt / saniye** ve **Veri akışı sürekliliği (%)** kartlarını gösterir.
- **S2 ablasyon karşılaştırması:** 28 s sabit, 11 s kısa sabit, `plan_only` (`ADAPTIVE_SPLIT=false`) ve tam adaptif karşılaştırma tablosu [report_results/ablation_comparison.md](report_results/ablation_comparison.md) dosyasındadır.
- **İstatistiksel anlamlılık analizi:** `python analyze_stats.py` komutu yalnızca Python standart kütüphanesiyle eşleştirilmiş t-testi, %95 güven aralığı ve etki büyüklüğü (`Cohen d_z`) üretir. Markdown çıktısı için `--output report_results/statistical_analysis.md` ekleyebilirsiniz.
- **Yapı testleri ve CI:** `tests/test_structure.py` dosyası yapılandırma, ClickHouse şeması, Docker Compose servisleri, Python sözdizimi ve Grafana panel çakışma kontrollerini doğrular. [GitHub Actions hattı](.github/workflows/ci.yml) her `push` ve `pull_request` işleminde testleri, arşiv doğrulamasını ve `docker compose config --quiet` kontrolünü otomatik çalıştırır.
- **Alternatif ağ profili:** [config/config_alt.yaml](config/config_alt.yaml), Manhattan ağını ve Checkpoint dosyalarını etkilemeden farklı bir OpenStreetMap bölgesi (Kadıköy / İstanbul) için ayrılmış örnek yapılandırmadır. `$env:CONFIG_PATH = "config/config_alt.yaml"` ile `python sumo_net/build_network.py` çalıştırarak kullanılabilir.
- **Opsiyonel koridor koordinasyonu (yeşil dalga / offset):** `decision_engine.corridor_offset` ayarı varsayılan olarak kapalıdır (`enabled: false`). Sarı fazlara dokunmadan yalnızca aktif yeşil fazı yumuşakça kaydırarak denemek için PowerShell’de `$env:CORRIDOR_OFFSET = "true"` verebilirsiniz.

### Grafana sorgularını doğrulama

[Sabit ve adaptif karşılaştırma panelinde](http://localhost:3000/d/adaptive-traffic-compare) senaryo ve tohum seçin. İlk beş kart her modun en son koşusunu alır. Koşu sürerken ölçümler kısmidir. Son kart tekrarları da içerir. Eşit ağırlıklı rapor için [deney arşivini](report_results/current/experiment_summary.md) kullanın.

- ClickHouse ve şema hazır olduğunda `python check_dashboards.py` iki panelin SQL sorgularını salt okunur çalıştırır. GitHub Actions aynı denetimi boş şemada uygular.
- Ana deneyler tamamlandıktan sonra `python check_dashboards.py --require-pairs` her senaryo ve tohum için iki modun, üç kavşağın, 180 pencerenin ve 10.800 ölçümün bulunduğunu denetler. Yalnızca GitHub'daki CSV dosyalarını indirmek ClickHouse'u doldurmaz.
- Canlı paneldeki süreklilik kartı 1 saniye adım, 60 saniye pencere ve üç kavşağa göre hesaplanır. Görünür son pencereye kadar koşunun başından itibaren kapsanan ölçümleri sayar. Dar bir zaman aralığı seçmek önceki pencereleri kayıp göstermez.

## Kaynaklar

Harita © [OpenStreetMap katkıda bulunanları](https://www.openstreetmap.org/copyright), ODbL. Sorgu sınırları 40,7538–40,7572° K ve 73,9745–73,9792° B. Temel bileşenler [SUMO ve TraCI](https://sumo.dlr.de/docs/TraCI.html), [Kafka](https://kafka.apache.org/), [Spark](https://spark.apache.org/), [ClickHouse](https://clickhouse.com/), [Grafana](https://grafana.com/) ve [Docker Compose](https://docs.docker.com/compose/). Python bağımlılıkları her servisin `requirements.txt` dosyasında yer alır.
