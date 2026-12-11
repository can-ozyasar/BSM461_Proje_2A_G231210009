**Tablo · Zarf arkası hacim hesabı** (otomatik: is/a1_tani.py; GB = 10^9 bayt)

| Büyüklük | Değer | Kaynak |
|---|---|---|
| Ortalama hız | 60.000 olay/s | senaryo kartı |
| Tepe yük | 120.000 olay/s (2×) | senaryo kartı |
| Olay başına bayt (JSON) | 142,8 B | ölçüldü: 3.000.000 satır (s3://ham/iot/) |
| Günlük olay | 5.184.000.000 | hız × 86.400 |
| Günlük ham JSON | 740,5 GB | günlük olay × bayt |
| 30 gün saklanan ham JSON (1 kopya) | 22,2 TB | × saklama süresi |
| Aynısı 3 kopyayla (üretim) | 66,6 TB | × 3 |
| Tepe giriş bant genişliği | 17,1 MB/s | tepe × bayt |
| 10× veri (30 gün, 1 kopya) | 222,1 TB | |
| 100× veri (30 gün, 1 kopya) | 2.221,5 TB | |
