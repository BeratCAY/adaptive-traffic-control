# S2 Ablasyon ve Kısa Sabit Yeşil Karşılaştırma Tablosu

Bu tablo, ana rapordaki **S2 zirve saat** bulgularını farklı kontrol yapılandırmalarıyla yan yana kıyaslamak için hazırlanmıştır. Tüm ana deney verileri [experiment_summary.md](current/experiment_summary.md) ve [Adaptif-Trafik-Raporu.pdf](../report/Adaptif-Trafik-Raporu.pdf) dosyalarından alınmıştır.

## 1. S2 Karşılaştırma Özeti (Tohumlar: 42, 101, 2026)

| Yöntem / Yapılandırma | Hat | Ort. Seyahat (sn) | Ort. Kuyruk (araç) | Ort. Bekleme (sn) | Throughput | Duruş Sayısı | Teleport | 28 s Sabite Göre Seyahat |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Sabit Zamanlı (28 s yeşil)** | Tam Kafka/Spark | 311,15 | 7,84 | 33,44 | 1.785,7 | 1.449,0 | 74,3 | Baz (%0,0) |
| **Kısa Sabit Yeşil (11 s yeşil)** | Sadece SUMO kontrolü* | 207,38 | — | — | — | — | — | +%33,4 kısalma |
| **Yalnız Merkezi Eşik (`plan_only`, `ADAPTIVE_SPLIT=false`)** | Tam Kafka/Spark | 211,10 | 1,90 | 3,00 | 2.455,0 | 1.682,0 | 0,7 | %32,2 kısalma |
| **Adaptif (Merkezi Eşik + Yerel Split)** | Tam Kafka/Spark | 191,08 | 2,04 | 2,79 | 2.553,0 | 1.798,7 | 0,0 | **+%38,6 kısalma** |

*\*11 saniyelik kısa sabit yeşil kontrolü mevcut raporda ayrı bir SUMO kontrolü olarak ölçülmüştür (tohum 42: 186,13 s, tohum 101: 213,34 s, tohum 2026: 222,68 s).*

## 2. Merkezi kontrolün ayrı ölçümü

24 Aralık 2026’da S2 aynı üç rota dosyasıyla ayrı bir Docker Compose ortamında çalıştırıldı. İlk 60 saniye sabit 28 saniyelik yeşille başladı. Merkezi kararlar açık, yerel dağıtım ve koridor koordinasyonu kapalıydı. Her koşuda 10.800 ölçüm ve 180 pencere doğrulandı. [Koşu kayıtları](plan_only_s2.json) rota özetlerini, sayaçları, pencere ortalamalarını ve uygulama gecikmelerini içerir.

| Tohum | Yalnız merkezi seyahat (sn) | Tam adaptif seyahat (sn) | Merkezi plan uygulaması | Yerel güncelleme |
|---|---:|---:|---:|---:|
| 42 | 187,85 | 166,22 | 9 | 0 |
| 101 | 215,92 | 213,46 | 7 | 0 |
| 2026 | 229,53 | 193,56 | 7 | 0 |

Tam adaptif kontrolün ortalama seyahat süresi yalnız merkezi kontrolün süresinden %9,5 daha düşük. Tam adaptif sütunu ana arşivden gelir. Üç tohumdaki farklar bu ağ ve talep için geçerlidir.

## 3. Deneyleri tekrarlama

### A. Kısa sabit yeşili tam hat üzerinde ayrıca sınama (11 s)
```powershell
python run_experiments.py --scenario S2 --seed 42 101 2026 --fixed-green 11
```

### B. Yalnız Merkezi Eşik (`plan_only`, yerel split kapalı) — Tam Hat
Tek bir S2 tohumu denemek için:
```powershell
$env:SCENARIO = "S2"
$env:CONTROL_MODE = "adaptive"
$env:ADAPTIVE_SPLIT = "false"
$env:CORRIDOR_OFFSET = "false"
$env:RANDOM_SEED = "42"
$env:STEP_DELAY_SEC = "0"
docker compose up -d --build --force-recreate decision-engine sumo-bridge
docker compose wait sumo-bridge
```
Üç tohumu otomatik olarak çalıştırmak için:
```powershell
python run_overnight.py --until 10:00
```
*(Bu betik temel tohumlarda `plan_only` koşularını otomatik çalıştırıp `report_results_overnight/overnight_summary.md` dosyasını üretir.)*

## 4. Yorum Notu
- Mevcut veride adaptif kontrol (**191,08 s**), 28 s sabit kontrolden (**311,15 s**) **%38,6**, 11 s kısa sabit yeşilden (**207,38 s**) ise **%7,9** daha düşük seyahat süresi sağlamıştır.
