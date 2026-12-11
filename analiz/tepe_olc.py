# -*- coding: utf-8 -*-
"""Kırılma 3 ölçümleri: kanit/kirilma-deneyi-tepe.txt + kanit/akis-tepe.log → olcumler.csv

  docker compose exec araclar python analiz/tepe_olc.py
"""
import csv, json, math, re, sys
sys.path.insert(0, "/kit/analiz")
from olcum import OLCUM_CSV, olcum_yaz

metin = open("/kit/kanit/kirilma-deneyi-tepe.txt", encoding="utf-8").read()
# her hız bloğu: "✓ toplam N olay" + "istenen H olay/s × 60 s; geçen süre S s" + ardından ILERLEME satırları
bloklar = re.findall(r"✓ toplam ([\d.]+) olay\s*\nüretici: istenen (\d+) olay/s × 60 s; geçen süre ([\d.]+) s(.*?)(?=✓ toplam|\d\d:\d\d:\d\d akış işi durduruldu|$)",
                     metin, re.S)
for toplam, hiz, sure, govde in bloklar:
    toplam = int(toplam.replace(".", "")); sure = float(sure)
    olcum_yaz("14", "Z11", f"tepe_{hiz}_uretici_gercek_hiz", toplam / sure, "olay/s", aciklama=f"istenen {hiz} olay/s")
    yiginlar = [json.loads(l.split("ILERLEME ", 1)[1]) for l in govde.splitlines() if "ILERLEME" in l]
    dolu = [y for y in yiginlar if y["satir"] > 0 and y.get("sorgu") == "A2_bolge"]
    if not dolu:
        dolu = [y for y in yiginlar if y["satir"] > 0]
    if dolu:
        olcum_yaz("14", "Z11", f"tepe_{hiz}_spark_isleme_hizi_en_yuksek", max(y["isleme_hizi"] for y in dolu), "olay/s",
                  aciklama="A2 sorgusu processedRowsPerSecond (Spark local[4])")
        olcum_yaz("14", "Z11", f"tepe_{hiz}_yigin_suresi_en_uzun", max(y["yigin_ms"] for y in dolu) / 1000, "s",
                  aciklama="tetik aralığı 10 s; > 10 s ise iş geride kalır")
m = re.search(r"([\d.]+) records/sec \(([\d.]+) MB/sec\)", metin)
if m:
    olcum_yaz("14", "Z11", "kafka_1_bolum_uretici", float(m.group(1)), "kayıt/s", aciklama=f"{m.group(2)} MB/s · kafka-producer-perf-test, acks=all, 143 B")
m = re.search(r"\n[\d-]+ [\d:]+, [\d-]+ [\d:]+, [\d.]+, ([\d.]+), \d+, ([\d.]+)", metin)
if m:
    olcum_yaz("14", "Z11", "kafka_1_bolum_tuketici", float(m.group(2)), "kayıt/s", aciklama=f"{m.group(1)} MB/s · kafka-consumer-perf-test")

# Üretim Kafka bölüm sayısı hesabı (ölçülen Spark çekirdek kapasitesi + ~%30 büyüme payı, 12'nin katı)
olc = {}
with open(OLCUM_CSV, encoding="utf-8") as f:
    for r in csv.DictReader(f):
        olc[r["olcum"]] = r["deger"]
if "tepe_6000_spark_isleme_hizi_en_yuksek" in olc and "cekirdek" in olc and "tepe_hiz" in olc:
    spark_hiz = float(olc["tepe_6000_spark_isleme_hizi_en_yuksek"])
    cek = float(olc["cekirdek"])
    tepe = float(olc["tepe_hiz"])
    gerekli = math.ceil(tepe / (spark_hiz / cek))
    uretim_bolum = max(12, ((math.ceil(gerekli * 1.3) + 11) // 12) * 12)
    olcum_yaz("11", "Z8", "uretim_bolum_sayisi", uretim_bolum, "bölüm",
              aciklama=f"hesaplanan {gerekli} görev + ~%30 pay, 12'nin katı")
