# -*- coding: utf-8 -*-
"""A1 uyarı gecikmesi: MongoDB'deki uyarıların uyari_zamani − son_kafka_zamani farkı (deneyler/uyari_deneyi.sh)."""
import sys
sys.path.insert(0, "/kit/araclar"); sys.path.insert(0, "/kit/analiz")
import pymongo
from ortak import MONGO_ADRES
from olcum import olcum_yaz

db = pymongo.MongoClient(MONGO_ADRES)["iot"]
uyarilar = list(db.uyari.find({"_id": {"$regex": "^sensor-101\\|"}}))
for u in sorted(uyarilar, key=lambda x: x["bas"]):
    print(f"  {u['_id']}  anomali {u['anomali']}/{u['olay']}  uyarı {u['uyari_zamani']:%H:%M:%S.%f}"[:-3])
if uyarilar:
    gec = [(u["uyari_zamani"] - u["son_kafka_zamani"]).total_seconds() for u in uyarilar]
    olcum_yaz("11", "Z8", "uyari_pencere_sayisi", len(uyarilar), "pencere", aciklama="sensor-101 için uyarı veren kayan pencere")
    olcum_yaz("11", "Z8", "uyari_gecikmesi_en_fazla", max(gec), "s", tekrar=len(gec),
              aciklama="uyarının MongoDB'ye yazıldığı an − olayın Kafka'ya ulaştığı an; kart sınırı 120 s")
else:
    olcum_yaz("11", "Z8", "uyari_pencere_sayisi", 0, "pencere", aciklama="UYARI ÇIKMADI")
