---
title: "IoT sensör telemetrisi — uçtan uca büyük veri hattı"
subtitle: "BSM 461 · Grup G231210009 · Şube 2A · Şablon 3 · Muhammed Can Özyaşar & Gökçe Çiçek Yağmur"
---

# Omurga şeması (0–2 dk)

![](../kanit/mimari.png)

- **Grup G231210009 (Şube 2A · Şablon 3 IoT):** Muhammed Can Özyaşar (`G231210009`) · Gökçe Çiçek Yağmur (`B221210019`)
- Kit: tek broker RF=1, tek S3, Spark `local[4]` → üretim: 3 broker RF=3 + `min.insync.replicas=2`, çok AZ'li S3, dağıtık küme
- Kart: 60.000 olay/s (tepe 120.000) · uyarı ≤ 120 s · %15 geç ≤ 2 dk · **kayıp 0** · 30 gün · p99 ≤ 200 ms

# Karar 1 — watermark 2 dk 30 sn (2–5 dk)

| Koşul | Sayıma girmeyen |
|---|---|
| Kart (%15 geç) · WM 2 dk 30 sn | 0 |
| %30 geç · WM 2 dk 30 sn | 0 |
| %30 geç · WM 30 sn | 4.142 (%27.22) |

- Kayıp 0 isteniyor → watermark ≥ en uzun gecikme (2 dk) + pay
- Bedeli: kesin sonuç ~2,5 dk gecikir → 120 s uyarıyı **A1 update kipi** karşılar: ölçülen uyarı gecikmesi **3,6 s**

# Karar 2 — Parquet + zstd, tarih bölümü, broadcast join

- JSON 430,7 MB → Parquet zstd 36,6 MB (**11,8×**); sorgu 4,45 s → 0,69 s
- Tek gün sorgusu: bölümsüz 0,44 s → `tarih=` bölümlü 0,26 s
- Join: sort-merge 2,76 s → broadcast 1,47 s (2 Exchange daha az)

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
- Tepe yük: kitte Spark ≈ 8.584 olay/s; kartın tepesi 120.000 → üretimde 84 bölüm + küme
- Asıl risk: gecikmenin üst sınırı 2 dk'yı aşarsa watermark kaybeder

# Analizden bir bulgu (9–10 dk)

![](../kanit/grafik-2-anomali-kayip.png)

Anomalilerin %35'i TX-200 modelinde ve en yoğun saat 06:00 (516 olay). 15 sensör ortancadan %10'dan fazla veri kaybediyor; en kötüsü sensor-117 (%30.8).

# Sorular
