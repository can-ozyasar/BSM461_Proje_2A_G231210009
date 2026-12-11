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
| Kart (%15 geç) · WM 2 dk 30 sn | {{wm_kart_sayima_girmeyen|n}} |
| %30 geç · WM 2 dk 30 sn | {{wm_gec30_sayima_girmeyen|n}} |
| %30 geç · WM 30 sn | {{wm_kisa30_sayima_girmeyen|n}} ({{wm_kisa30_sayima_girmeyen|aciklama}}) |

- Kayıp 0 isteniyor → watermark ≥ en uzun gecikme (2 dk) + pay
- Bedeli: kesin sonuç ~2,5 dk gecikir → 120 s uyarıyı **A1 update kipi** karşılar: ölçülen uyarı gecikmesi **{{uyari_gecikmesi_en_fazla|1}} s**

# Karar 2 — Parquet + zstd, tarih bölümü, broadcast join

- JSON {{json_boyut|mb}} MB → Parquet zstd {{parquet_zstd_boyut|mb}} MB (**{{json_parquet_oran_zstd|1}}×**); sorgu {{sorgu_json|2}} s → {{sorgu_parquet_zstd|2}} s
- Tek gün sorgusu: bölümsüz {{duzen_bolumsuz_tek_gun_sorgu|2}} s → `tarih=` bölümlü {{duzen_tarih_tek_gun_sorgu|2}} s
- Join: sort-merge {{tam_join_sortmerge_sure|2}} s → broadcast {{tam_join_broadcast_sure|2}} s (2 Exchange daha az)

# Canlı gösterim (5–7 dk)

- Terminal 1: `uretici.py --grup G231210009 --sablon iot --hiz 50`
- Terminal 2: `spark-submit is/akis_is.py` (konsolda A1 uyarıları, A2 pencereleri)
- Terminal 3: `analiz/pano.py` → `kanit/pano.png`
- Yedek: ekran kaydı

# Nerede kırılır? (7–9 dk)

- Kafka 40 sn öldü → üretici tamponladı, akış checkpoint'ten devam etti; kayıp {{kirilma_kafka_sayima_girmeyen|n}}
- Akış işi `kill -9` + yeniden başlatma → kayıp {{yeniden_baslatma_sayima_girmeyen|n}}, çift yazım {{yeniden_baslatma_cift_yazilan_pencere|n}} (**tam bir kez**)
- Yazma ortasında kesme → Delta eski sürümü okur, çıplak Parquet okunamaz
- S3 120 sn durdu → toplu iş hata vermeden asılı kaldı, S3 gelince bitti (sessiz kırılma)
- Tepe yük: kitte Spark ≈ {{tepe_6000_spark_isleme_hizi_en_yuksek|n}} olay/s; kartın tepesi {{tepe_hiz|n}} → üretimde {{uretim_bolum_sayisi|n}} bölüm + küme
- Asıl risk: gecikmenin üst sınırı 2 dk'yı aşarsa watermark kaybeder

# Analizden bir bulgu (9–10 dk)

![](../kanit/grafik-2-anomali-kayip.png)

{{metin:kanit/bulgu-2.txt}}

# Sorular
