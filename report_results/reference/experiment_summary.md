# Deneysel Karşılaştırma Sonuçları (3 Seed Ortalaması: 42, 101, 2026)

Her tohum eşit ağırlıklıdır. Yüzdeler tabloda gösterilen ortalamalar üzerinden hesaplanır.

## 1. Trafik Performans Metrikleri (6 Temel Metrik + Doluluk + % Değişim)

| Senaryo | Mod | Ort. Kuyruk | Ort. Bekleme (sn) | Ort. Seyahat (sn) | Throughput | Ort. Hız (m/s) | Duruş Sayısı | Ort. Doluluk | Kuyruk (%) | Bekleme (%) | Seyahat (%) | Throughput (%) | Hız (%) | Duruş (%) | Doluluk (%) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| S1 | Fixed-Time | 1.93 | 7.74 | 155.09 | 1403.0 | 4.05 | 847.0 | 0.0295 | - | - | - | - | - | - | - |
| S1 | Adaptive | 1.41 | 4.93 | 143.68 | 1408.7 | 4.75 | 815.7 | 0.0242 | %+26.9 | %+36.3 | %+7.4 | %+0.4 | %+17.3 | %+3.7 | %+18.0 |
| S2 | Fixed-Time | 7.69 | 33.36 | 311.15 | 1785.7 | 3.13 | 1449.0 | 0.0881 | - | - | - | - | - | - | - |
| S2 | Adaptive | 8.67 | 33.93 | 346.27 | 1804.0 | 3.4 | 1565.7 | 0.0969 | %-12.7 | %-1.7 | %-11.3 | %+1.0 | %+8.6 | %-8.1 | %-10.0 |
| S3 | Fixed-Time | 2.76 | 8.75 | 146.44 | 1929.0 | 3.97 | 1172.0 | 0.0397 | - | - | - | - | - | - | - |
| S3 | Adaptive | 2.34 | 6.47 | 137.63 | 1939.7 | 4.61 | 1154.7 | 0.0360 | %+15.2 | %+26.1 | %+6.0 | %+0.6 | %+16.1 | %+1.5 | %+9.3 |

## 2. Sağkalım Yanlılığı ve Ek Simülasyon Göstergeleri

| Senaryo | Mod | Ort. Biten Araç | Ort. Tamamlanmayan Araç | Ort. Seyahat (Kalanlar Dâhil, sn) | Ağırlıklı Hız (SUMO, m/s) | Ort. Teleport |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| S1 | Fixed-Time | 719.0 | 35.0 | 151.96 | 2.64 | 0.0 |
| S1 | Adaptive | 721.3 | 32.7 | 141.09 | 3.31 | 0.0 |
| S2 | Fixed-Time | 945.7 | 263.7 | 465.85 | 1.54 | 74.3 |
| S2 | Adaptive | 948.7 | 261.3 | 508.54 | 1.46 | 89.0 |
| S3 | Fixed-Time | 1072.3 | 47.7 | 145.18 | 2.71 | 0.0 |
| S3 | Adaptive | 1073.0 | 47.0 | 136.56 | 3.02 | 0.0 |

## 3. Sistem Performansı ve İki Katmanlı Sinyal Geçiş Metrikleri

| Senaryo | Mod | Ort. E2E (ms) | P95 E2E (ms) | Maks. E2E (ms) | E2E Örnek | Kayıt/sn | Producer ACK (%) | Ort. CH Pencere Satırı | `[PLAN]` Geçiş | `PLAN_HIGH` | `[SPLIT]` Güncelleme |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| S1 | Fixed-Time | - | - | - | 0 | 54.68 | %100.0 | 117.0 | 0 | 0 | 0 |
| S1 | Adaptive | 7325.4 | 7494.4 | 7498.4 | 13 | 51.08 | %100.0 | 125.0 | 13 | 0 | 9 |
| S2 | Fixed-Time | - | - | - | 0 | 53.63 | %100.0 | 119.0 | 0 | 0 | 0 |
| S2 | Adaptive | 8080.7 | 8532.8 | 8537.8 | 21 | 48.48 | %100.0 | 133.0 | 21 | 5 | 2 |
| S3 | Fixed-Time | - | - | - | 0 | 54.47 | %100.0 | 118.0 | 0 | 0 | 0 |
| S3 | Adaptive | 7851.3 | 8425.0 | 8434.3 | 18 | 49.93 | %100.0 | 129.0 | 18 | 0 | 18 |

## 4. Tohum (Seed) Bazlı Dağılım (Ortalama ± Std, Medyan, Min–Maks)

| Senaryo | Mod | Seyahat (sn) | Kuyruk | Bekleme (sn) | Duruş Sayısı | Kalan Araç | Teleport |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| S1 | Fixed-Time | 155.09 ± 4.68 (med 153.10, 151.74–160.44) | 1.93 ± 0.11 (med 1.88, 1.86–2.06) | 7.74 ± 0.82 (med 7.28, 7.27–8.69) | 847.0 ± 13.1 (med 849.0, 833.0–859.0) | 35.0 ± 4.6 (med 34.0, 31.0–40.0) | 0.0 ± 0.0 (med 0.0, 0.0–0.0) |
| S1 | Adaptive | 143.68 ± 6.59 (med 140.52, 139.26–151.26) | 1.41 ± 0.37 (med 1.21, 1.19–1.83) | 4.93 ± 1.51 (med 4.14, 3.99–6.68) | 815.7 ± 16.3 (med 819.0, 798.0–830.0) | 32.7 ± 8.0 (med 32.0, 25.0–41.0) | 0.0 ± 0.0 (med 0.0, 0.0–0.0) |
| S2 | Fixed-Time | 311.15 ± 81.27 (med 305.67, 232.76–395.02) | 7.69 ± 5.57 (med 6.02, 3.16–13.90) | 33.36 ± 26.96 (med 28.34, 9.26–62.49) | 1449.0 ± 180.3 (med 1352.0, 1338.0–1657.0) | 263.7 ± 125.4 (med 275.0, 133.0–383.0) | 74.3 ± 59.0 (med 77.0, 14.0–132.0) |
| S2 | Adaptive | 346.27 ± 73.30 (med 366.01, 265.12–407.68) | 8.67 ± 4.99 (med 10.64, 3.00–12.38) | 33.93 ± 23.24 (med 39.98, 8.26–53.54) | 1565.7 ± 245.2 (med 1682.0, 1284.0–1731.0) | 261.3 ± 115.6 (med 322.0, 128.0–334.0) | 89.0 ± 57.9 (med 113.0, 23.0–131.0) |
| S3 | Fixed-Time | 146.44 ± 2.14 (med 145.24, 145.17–148.91) | 2.76 ± 0.10 (med 2.74, 2.68–2.87) | 8.75 ± 0.54 (med 8.46, 8.40–9.37) | 1172.0 ± 23.4 (med 1185.0, 1145.0–1186.0) | 47.7 ± 17.2 (med 45.0, 32.0–66.0) | 0.0 ± 0.0 (med 0.0, 0.0–0.0) |
| S3 | Adaptive | 137.63 ± 2.12 (med 136.44, 136.38–140.08) | 2.34 ± 0.18 (med 2.32, 2.17–2.53) | 6.47 ± 0.42 (med 6.31, 6.16–6.95) | 1154.7 ± 3.1 (med 1154.0, 1152.0–1158.0) | 47.0 ± 15.1 (med 42.0, 35.0–64.0) | 0.0 ± 0.0 (med 0.0, 0.0–0.0) |

## 5. Metodolojik Notlar ve İşaret Kuralı

- **Yüzde (%) işaret kuralı:** Kuyruk, Bekleme, Seyahat, Duruş ve Doluluk sütunlarında **pozitif (`+`) değer azalma/iyileşmeyi**, Throughput ve Hız sütunlarında **pozitif (`+`) değer artış/iyileşmeyi** ifade eder.
- **Sağkalım yanlılığı (right-censoring):** `Ort. Seyahat (sn)` yalnızca simülasyonu tamamlayan (`arrived`) araçlar üzerinden hesaplanır. Bölüm 2'deki `Ort. Seyahat (Kalanlar Dâhil, sn)` ise simülasyon sonunda ağda kalan araçların geçen süresini alt sınır olarak içerir.
- **Süreklilik kapsamı:** `Producer ACK (%)` yalnızca `SUMO -> Kafka Producer` iletimini ölçer. `Spark -> ClickHouse` hattı ayrıca `Ort. CH Pencere Satırı` sütunuyla doğrulanır.
- **Uçtan uca (E2E) gecikme tabanı:** Yalnızca merkezi `[PLAN]` geçiş anlarında ölçülür ve Spark `append` modundaki `watermark (2 seconds) + trigger (3 seconds)` pencere kapanış tabanını içerir.
- **İki katmanlı kontrol mimarisi:** Merkezi `decision-engine` katmanı `[PLAN]` (`LOW/MEDIUM/HIGH`) seçimini Kafka/Spark üzerinden yapar. Yerel `sumo-bridge` aktüatör katmanı ise aktif planın toplam yeşil bütçesi içinde periyodik `[SPLIT]` dengelemesi uygular.
- **Örtüşen pencere uyarısı:** Spark `10 seconds` pencere / `5 seconds` kaydırma kullandığı için bir kayıt birden fazla pencerede yer alabilir. Geçiş ve duruş toplamları SUMO’dan alınır.
