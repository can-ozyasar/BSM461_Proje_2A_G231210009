| Alan | Tip | Anlamı | Örnek | Ölçülen aralık / not |
|---|---|---|---|---|
| olay_zamani | ISO-8601 metin (UTC) → timestamp | Ölçümün sensörde alındığı an (olay zamanı) | 2026-12-09T21:50:51.558Z | 2026-11-26 00:00:00.339000 → 2026-12-09 23:59:59.987000 |
| sensor_id | metin | Sensör kimliği (Kafka anahtarı) | sensor-133 | 200 farklı değer |
| bolge | metin | Sensörün coğrafi bölgesi | Marmara | 7 farklı değer |
| sicaklik | double, °C | Sıcaklık | 18.39 | yüzdelik 0/1/50/99/99,9/100: [4.19, 7.76, 21.69, 35.94, 56.68, 75.66] |
| nem | double, % | Bağıl nem | 49.6 | yüzdelik: [31.6, 39.9, 50.5, 67.5, 69.9, 74.9] |
| titresim | double, g | Titreşim | 0.24 | yüzdelik: [0.0, 0.084, 0.2, 0.326, 3.348, 3.999] |

Boyut tablosu `s3://ham/boyut/iot/sensorler.csv`: sensor_id, bolge, model, kurulum_yili (200 satır).
