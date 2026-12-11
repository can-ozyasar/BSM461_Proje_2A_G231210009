---
title: "IoT sensör telemetrisi — uçtan uca büyük veri hattı"
subtitle: "BSM 461 · Grup G231210009 · Şube 2A · Şablon 3"
---

# Omurga şeması (0–2 dk)

![](../kanit/mimari.png)

- Kit: tek broker RF=1, tek S3, Spark local → üretim: 3 broker RF=3 + `min.insync.replicas=2`, çok AZ'li S3, küme
- Kart: 60.000 olay/s (tepe 120.000) · uyarı ≤ 120 s · %15 geç ≤ 2 dk · **kayıp 0** · 30 gün · p99 ≤ 200 ms

# Karar 1 — watermark 2 dk 30 sn (2–5 dk)

| Koşul | Sayıma girmeyen |
|---|---|
| Kart (%15 geç) · WM 2 dk 30 sn | 0 |
| %30 geç · WM 2 dk 30 sn | 0 |
| %30 geç · WM 30 sn | 3.583 (%24.23) |

- Kayıp 0 isteniyor → watermark ≥ en uzun gecikme (2 dk) + pay
- Bedeli: kesin sonuç ~2,5 dk gecikir → 120 s uyarıyı **A1 update kipi** karşılar: ölçülen uyarı gecikmesi **11,3 s**

# Karar 2 — Parquet + zstd, tarih bölümü, broadcast join

- JSON 430,7 MB → Parquet zstd 36,6 MB (**11,8×**); sorgu 4,92 s → 1,38 s
- Tek gün sorgusu: bölümsüz 0,70 s → `tarih=` bölümlü 0,43 s
- Join: sort-merge 3,18 s → broadcast 1,99 s (2 Exchange daha az)

# Canlı gösterim (5–7 dk)

- Terminal 1: `uretici.py --grup G231210009 --sablon iot --hiz 50`
- Terminal 2: `spark-submit is/akis_is.py` (konsolda A1 uyarıları, A2 pencereleri)
- Terminal 3: `analiz/pano.py` → `kanit/pano.png`
- Yedek: ekran kaydı

# Nerede kırılır? (7–9 dk)

- Kafka 40 sn öldü → üretici tamponladı, akış checkpoint'ten devam etti; kayıp 0
- Akış işi `kill -9` + yeniden başlatma → kayıp 0, çift yazım 0 (**tam bir kez**)
- Yazma ortasında kesme → Delta eski sürümü okur, çıplak Parquet okunamaz
- S3 120 sn durdu → toplu iş hata vermeden asılı kaldı, S3 gelince bitti (sessiz kırılma)
- Tepe yük: kitte Spark ≈ 1.492 olay/s; kartın tepesi 120.000 → üretimde 48 bölüm + küme
- Asıl risk: gecikmenin üst sınırı 2 dk'yı aşarsa watermark kaybeder

# Analizden bir bulgu (9–10 dk)

![](../kanit/grafik-2-anomali-kayip.png)

Anomalilerin %34'i TX-200 modelinde ve en yoğun saat 14:00 (524 olay). 15 sensör ortancadan %10'dan fazla veri kaybediyor; en kötüsü sensor-117 (%30.6).

# Sorular
