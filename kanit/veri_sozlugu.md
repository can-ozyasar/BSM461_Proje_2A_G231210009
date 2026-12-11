| Alan | Tip | Anlamı | Örnek | Ölçülen aralık / not |
|---|---|---|---|---|
| olay_zamani | ISO-8601 metin (UTC) → timestamp | Ölçümün sensörde alındığı an (olay zamanı) | 2026-12-10T22:12:15.857Z | 2026-11-27 00:00:00.339000 → 2026-12-10 23:59:59.987000 |
| sensor_id | metin | Sensör kimliği (Kafka anahtarı) | sensor-041 | 200 farklı değer |
| bolge | metin | Sensörün coğrafi bölgesi | Güneydoğu | 7 farklı değer |
| sicaklik | double, °C | Sıcaklık | 26.88 | yüzdelik 0/1/50/99/99,9/100: [4.19, 7.76, 21.69, 35.94, 57.01, 75.91] |
| nem | double, % | Bağıl nem | 47.9 | yüzdelik: [31.6, 39.9, 50.5, 67.5, 69.9, 74.9] |
| titresim | double, g | Titreşim | 0.218 | yüzdelik: [0.0, 0.084, 0.2, 0.326, 3.385, 3.999] |

Boyut tablosu `s3://ham/boyut/iot/sensorler.csv`: sensor_id, bolge, model, kurulum_yili (200 satır).
