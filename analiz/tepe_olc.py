# -*- coding: utf-8 -*-
"""Kırılma 3 ölçümleri: kanit/kirilma-deneyi-tepe.txt + kanit/akis-tepe.log → olcumler.csv

  docker compose exec araclar python analiz/tepe_olc.py
"""
import json, re, sys
sys.path.insert(0, "/kit/analiz")
from olcum import olcum_yaz

metin = open("/kit/kanit/kirilma-deneyi-tepe.txt", encoding="utf-8").read()
# her hız bloğu: "✓ toplam N olay" + "istenen H olay/s × 60 s; geçen süre S s" + ardından ILERLEME satırları
bloklar = re.findall(r"✓ toplam ([\d.]+) olay\s*\nüretici: istenen (\d+) olay/s × 60 s; geçen süre ([\d.]+) s(.*?)(?=✓ toplam|\d\d:\d\d:\d\d akış işi durduruldu|$)",
                     metin, re.S)
for toplam, hiz, sure, govde in bloklar:
    toplam = int(toplam.replace(".", "")); sure = float(sure)
    olcum_yaz("14", "Z11", f"tepe_{hiz}_uretici_gercek_hiz", toplam / sure, "olay/s", aciklama=f"istenen {hiz} olay/s")
    yiginlar = [json.loads(l.split("ILERLEME ", 1)[1]) for l in govde.splitlines() if "ILERLEME" in l]
    dolu = [y for y in yiginlar if y["satir"] > 0]
    if dolu:
        olcum_yaz("14", "Z11", f"tepe_{hiz}_spark_isleme_hizi_en_yuksek", max(y["isleme_hizi"] for y in dolu), "olay/s",
                  aciklama="A2 sorgusu processedRowsPerSecond (local[*])")
        olcum_yaz("14", "Z11", f"tepe_{hiz}_yigin_suresi_en_uzun", max(y["yigin_ms"] for y in dolu) / 1000, "s",
                  aciklama="tetik aralığı 10 s; > 10 s ise iş geride kalır")
m = re.search(r"([\d.]+) records/sec \(([\d.]+) MB/sec\)", metin)
if m:
    olcum_yaz("14", "Z11", "kafka_1_bolum_uretici", float(m.group(1)), "kayıt/s", aciklama=f"{m.group(2)} MB/s · kafka-producer-perf-test, acks=all, 143 B")
m = re.search(r"\n[\d-]+ [\d:]+, [\d-]+ [\d:]+, [\d.]+, ([\d.]+), \d+, ([\d.]+)", metin)
if m:
    olcum_yaz("14", "Z11", "kafka_1_bolum_tuketici", float(m.group(2)), "kayıt/s", aciklama=f"{m.group(1)} MB/s · kafka-consumer-perf-test")
