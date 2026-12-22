# Deneysel Karşılaştırma Sonuçları (3 Seed Ortalaması: 42, 101, 2026)

Her tohum eşit ağırlıklıdır. Yüzdeler tabloda gösterilen ortalamalar üzerinden hesaplanır.

## 1. Trafik Performans Metrikleri (6 Temel Metrik + Doluluk + % Değişim)

| Senaryo | Mod | Ort. Kuyruk | Ort. Bekleme (sn) | Ort. Seyahat (sn) | Throughput | Ort. Hız (m/s) | Duruş Sayısı | Ort. Doluluk | Kuyruk (%) | Bekleme (%) | Seyahat (%) | Throughput (%) | Hız (%) | Duruş (%) | Doluluk (%) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| S1 | Fixed-Time | 1.99 | 7.95 | 155.09 | 1403.0 | 4.2 | 847.0 | 0.0303 | - | - | - | - | - | - | - |
| S1 | Adaptive | 0.64 | 1.62 | 129.88 | 1410.3 | 5.87 | 828.0 | 0.0166 | %+67.8 | %+79.6 | %+16.3 | %+0.5 | %+39.8 | %+2.2 | %+45.2 |
| S2 | Fixed-Time | 7.84 | 33.44 | 311.15 | 1785.7 | 3.16 | 1449.0 | 0.0897 | - | - | - | - | - | - | - |
| S2 | Adaptive | 2.04 | 2.79 | 191.08 | 2553.0 | 5.12 | 1798.7 | 0.0413 | %+74.0 | %+91.7 | %+38.6 | %+43.0 | %+62.0 | %-24.1 | %+54.0 |
| S3 | Fixed-Time | 2.81 | 8.97 | 146.44 | 1929.0 | 4.06 | 1172.0 | 0.0404 | - | - | - | - | - | - | - |
| S3 | Adaptive | 1.05 | 1.9 | 120.4 | 1962.0 | 5.77 | 1229.7 | 0.0240 | %+62.6 | %+78.8 | %+17.8 | %+1.7 | %+42.1 | %-4.9 | %+40.6 |

## 2. Sağkalım Yanlılığı ve Ek Simülasyon Göstergeleri

| Senaryo | Mod | Ort. Biten Araç | Ort. Tamamlanmayan Araç | Ort. Seyahat (Kalanlar Dâhil, sn) | Ağırlıklı Hız (SUMO, m/s) | Ort. Teleport |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| S1 | Fixed-Time | 719.0 | 35.0 | 151.96 | 2.64 | 0.0 |
| S1 | Adaptive | 723.0 | 31.0 | 127.81 | 4.83 | 0.0 |
| S2 | Fixed-Time | 945.7 | 263.7 | 465.85 | 1.54 | 74.3 |
| S2 | Adaptive | 1305.7 | 42.0 | 188.62 | 3.51 | 0.0 |
| S3 | Fixed-Time | 1072.3 | 47.7 | 145.18 | 2.71 | 0.0 |
| S3 | Adaptive | 1082.3 | 37.7 | 119.26 | 4.6 | 0.0 |

## 3. Sistem Performansı ve İki Katmanlı Sinyal Geçiş Metrikleri

| Senaryo | Mod | Ort. E2E (ms) | P95 E2E (ms) | Maks. E2E (ms) | E2E Örnek | Kayıt/sn | Producer ACK (%) | Ort. CH Pencere Satırı | `[PLAN]` Geçiş | `PLAN_HIGH` | `[SPLIT]` Güncelleme |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| S1 | Fixed-Time | - | - | - | 0 | 138.19 | %100.0 | 180.0 | 0 | 0 | 0 |
| S1 | Adaptive | 1860.3 | 3391.5 | 3395.7 | 18 | 115.41 | %100.0 | 180.0 | 18 | 0 | 25 |
| S2 | Fixed-Time | - | - | - | 0 | 123.63 | %100.0 | 180.0 | 0 | 0 | 0 |
| S2 | Adaptive | 1194.6 | 1908.9 | 1915.6 | 27 | 118.17 | %100.0 | 180.0 | 27 | 1 | 27 |
| S3 | Fixed-Time | - | - | - | 0 | 147.95 | %100.0 | 180.0 | 0 | 0 | 0 |
| S3 | Adaptive | 1344.2 | 2263.3 | 2274.7 | 26 | 116.19 | %100.0 | 180.0 | 26 | 0 | 38 |

## 4. Tohum (Seed) Bazlı Dağılım (Ortalama ± Std, Medyan, Min–Maks)

| Senaryo | Mod | Seyahat (sn) | Kuyruk | Bekleme (sn) | Duruş Sayısı | Kalan Araç | Teleport |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| S1 | Fixed-Time | 155.09 ± 4.68 (med 153.10, 151.74–160.44) | 1.99 ± 0.11 (med 1.93, 1.91–2.11) | 7.95 ± 0.80 (med 7.51, 7.47–8.87) | 847.0 ± 13.1 (med 849.0, 833.0–859.0) | 35.0 ± 4.6 (med 34.0, 31.0–40.0) | 0.0 ± 0.0 (med 0.0, 0.0–0.0) |
| S1 | Adaptive | 129.88 ± 0.96 (med 129.58, 129.10–130.95) | 0.64 ± 0.01 (med 0.64, 0.63–0.65) | 1.62 ± 0.02 (med 1.62, 1.60–1.63) | 828.0 ± 20.5 (med 827.0, 808.0–849.0) | 31.0 ± 6.6 (med 30.0, 25.0–38.0) | 0.0 ± 0.0 (med 0.0, 0.0–0.0) |
| S2 | Fixed-Time | 311.15 ± 81.27 (med 305.67, 232.76–395.02) | 7.84 ± 5.44 (med 6.43, 3.24–13.84) | 33.44 ± 26.09 (med 29.41, 9.61–61.31) | 1449.0 ± 180.3 (med 1352.0, 1338.0–1657.0) | 263.7 ± 125.4 (med 275.0, 133.0–383.0) | 74.3 ± 59.0 (med 77.0, 14.0–132.0) |
| S2 | Adaptive | 191.08 ± 23.72 (med 193.56, 166.22–213.46) | 2.04 ± 0.11 (med 2.01, 1.95–2.16) | 2.79 ± 0.11 (med 2.74, 2.72–2.92) | 1798.7 ± 95.6 (med 1746.0, 1741.0–1909.0) | 42.0 ± 8.2 (med 40.0, 35.0–51.0) | 0.0 ± 0.0 (med 0.0, 0.0–0.0) |
| S3 | Fixed-Time | 146.44 ± 2.14 (med 145.24, 145.17–148.91) | 2.81 ± 0.12 (med 2.76, 2.73–2.95) | 8.97 ± 0.62 (med 8.65, 8.57–9.68) | 1172.0 ± 23.4 (med 1185.0, 1145.0–1186.0) | 47.7 ± 17.2 (med 45.0, 32.0–66.0) | 0.0 ± 0.0 (med 0.0, 0.0–0.0) |
| S3 | Adaptive | 120.40 ± 0.70 (med 120.48, 119.66–121.06) | 1.05 ± 0.02 (med 1.05, 1.03–1.07) | 1.90 ± 0.03 (med 1.91, 1.87–1.93) | 1229.7 ± 32.9 (med 1244.0, 1192.0–1253.0) | 37.7 ± 9.9 (med 33.0, 31.0–49.0) | 0.0 ± 0.0 (med 0.0, 0.0–0.0) |

## 5. Metodolojik Notlar ve İşaret Kuralı

- **Yüzde (%) işaret kuralı:** Kuyruk, Bekleme, Seyahat, Duruş ve Doluluk sütunlarında **pozitif (`+`) değer azalma/iyileşmeyi**, Throughput ve Hız sütunlarında **pozitif (`+`) değer artış/iyileşmeyi** ifade eder.
- **Sağkalım yanlılığı (right-censoring):** `Ort. Seyahat (sn)` yalnızca simülasyonu tamamlayan (`arrived`) araçlar üzerinden hesaplanır. Bölüm 2'deki `Ort. Seyahat (Kalanlar Dâhil, sn)` ise simülasyon sonunda ağda kalan araçların geçen süresini alt sınır olarak içerir.
- **Süreklilik kapsamı:** `Producer ACK (%)` yalnızca `SUMO -> Kafka Producer` iletimini ölçer. `Spark -> ClickHouse` hattı ayrıca `Ort. CH Pencere Satırı` sütunuyla doğrulanır.
- Uçtan uca gecikme, pencerenin son ölçümünden planın TraCI ile uygulanmasına kadar geçen gerçek süredir. Yerel süre güncellemeleri bu ölçüme girmez.
- Spark her 60 simülasyon saniyesinde tam bir pencere üretir. Her ölçüm yalnızca bir pencerede sayılır.
- İki mod aynı 28 saniyelik sabit yeşille başlar. Adaptif modda ilk pencere bitince orta plana geçiş de uygulama sayısına dahildir.

## 6. Akış doğrulaması

| Senaryo | Mod | Kafka ACK | Spark kayıt | İşlenen kayıt/sn |
|---|---|---:|---:|---:|
| S1 | fixed | 32400 | 32400 | 138.20 |
| S1 | adaptive | 32400 | 32400 | 115.41 |
| S2 | fixed | 32400 | 32400 | 123.63 |
| S2 | adaptive | 32400 | 32400 | 118.18 |
| S3 | fixed | 32400 | 32400 | 147.96 |
| S3 | adaptive | 32400 | 32400 | 116.20 |

Spark hızı, ilk üretimden son pencerenin yazılmasına kadar geçen gerçek süreyi içerir.
