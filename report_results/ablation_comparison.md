# S2 Ablasyon ve Kısa Sabit Yeşil Karşılaştırma Tablosu

Bu tablo, ana rapordaki **S2 zirve saat** bulgularını farklı kontrol yapılandırmalarıyla yan yana kıyaslamak için hazırlanmıştır. Tüm ana deney verileri [experiment_summary.md](current/experiment_summary.md) ve [Adaptif-Trafik-Raporu.pdf](../report/Adaptif-Trafik-Raporu.pdf) dosyalarından alınmıştır.

## 1. S2 Karşılaştırma Özeti (Tohumlar: 42, 101, 2026)

| Yöntem / Yapılandırma | Hat | Ort. Seyahat (sn) | Ort. Kuyruk (araç) | Ort. Bekleme (sn) | Throughput | Duruş Sayısı | Teleport | 28 s Sabite Göre Seyahat |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Sabit Zamanlı (28 s yeşil)** | Tam Kafka/Spark | 311,15 | 7,84 | 33,44 | 1.785,7 | 1.449,0 | 74,3 | Baz (%0,0) |
| **Kısa Sabit Yeşil (11 s yeşil)** | Sadece SUMO kontrolü* | 207,38 | — | — | — | — | — | +%33,4 kısalma |
| **Yalnız Merkezi Eşik (`plan_only`, `ADAPTIVE_SPLIT=false`)** | Tam Kafka/Spark | _Koşu bekleniyor_ | _Koşu bekleniyor_ | _Koşu bekleniyor_ | _Koşu bekleniyor_ | _Koşu bekleniyor_ | _Koşu bekleniyor_ | — |
| **Adaptif (Merkezi Eşik + Yerel Split)** | Tam Kafka/Spark | 191,08 | 2,04 | 2,79 | 2.553,0 | 1.798,7 | 0,0 | **+%38,6 kısalma** |

*\*11 saniyelik kısa sabit yeşil kontrolü mevcut raporda ayrı bir SUMO kontrolü olarak ölçülmüştür (tohum 42: 186,13 s, tohum 101: 213,34 s, tohum 2026: 222,68 s).*

## 2. Eksik Tam-Hat (`Kafka/Spark`) Koşularını Çalıştırma

Çalışan deney tamamlandıktan sonra proje kök dizininde aşağıdaki komutlarla eksik iki yapılandırmayı tam Kafka/Spark hattından geçirebilirsiniz:

### A. Kısa Sabit Yeşil (11 s) — Tam Hat
```powershell
python run_experiments.py --scenario S2 --seed 42 101 2026 --fixed-green 11
```

### B. Yalnız Merkezi Eşik (`plan_only`, yerel split kapalı) — Tam Hat
Tek bir S2 tohumu denemek için:
```powershell
$env:SCENARIO = "S2"
$env:CONTROL_MODE = "adaptive"
$env:ADAPTIVE_SPLIT = "false"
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

## 3. Yorum Notu
- Mevcut veride adaptif kontrol (**191,08 s**), 28 s sabit kontrolden (**311,15 s**) **%38,6**, 11 s kısa sabit yeşilden (**207,38 s**) ise **%7,9** daha düşük seyahat süresi sağlamıştır.
- `plan_only` (`ADAPTIVE_SPLIT=false`) tam-hat koşuları tamamlandığında yukarıdaki satır güncellenerek merkezi eşik kararları ile yerel süre dengelemesinin katkısı ayrı ayrı raporlanabilir.
