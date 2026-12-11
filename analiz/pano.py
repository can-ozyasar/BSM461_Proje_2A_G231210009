# -*- coding: utf-8 -*-
"""ADIM 12 · Pano (Z9, şablon 3): MongoDB'deki servis verisinden düzenli yenilenen pano.

  docker compose exec araclar python analiz/pano.py             # 30 sn'de bir yeniler (Ctrl+C ile dur)
  docker compose exec araclar python analiz/pano.py --bir-kez   # tek sefer

Ne gösterir: (1) son günün bölge başına anomali sayısı, (2) en çok veri kaybeden sensörler,
(3) akış işinin son uyarıları (A1). Verisi: MongoDB iot.sensor_gunluk ve iot.uyari (servis deposu).
Çıktı: kanit/pano.png (tarayıcıda/IDE'de açık tutulursa kendiliğinden yenilenir).
"""
import argparse, sys, time
from datetime import datetime
sys.path.insert(0, "/kit/araclar")
import pymongo
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from ortak import MONGO_ADRES

ap = argparse.ArgumentParser(); ap.add_argument("--bir-kez", action="store_true"); ap.add_argument("--aralik", type=int, default=30)
a = ap.parse_args()
db = pymongo.MongoClient(MONGO_ADRES)["iot"]


def ciz():
    son = max(db.sensor_gunluk.distinct("tarih"))
    bolge = list(db.sensor_gunluk.aggregate([{"$match": {"tarih": son}},
                                             {"$group": {"_id": "$bolge", "anomali": {"$sum": "$anomali"}}},
                                             {"$sort": {"anomali": -1}}]))
    kayip = list(db.sensor_gunluk.aggregate([{"$group": {"_id": "$sensor_id", "k": {"$avg": "$kayip_orani"}}},
                                             {"$sort": {"k": -1}}, {"$limit": 10}]))
    uyari = list(db.uyari.find({}, {"sensor_id": 1, "bas": 1, "anomali": 1}).sort("bit", -1).limit(10))
    fig, ax = plt.subplots(1, 3, figsize=(15, 4.5))
    ax[0].bar([b["_id"] for b in bolge], [b["anomali"] for b in bolge], color="#c0504d")
    ax[0].set_title(f"Bölge başına anomali · {son}", loc="left"); ax[0].tick_params(axis="x", rotation=40)
    ax[1].barh([k["_id"] for k in kayip][::-1], [100 * k["k"] for k in kayip][::-1], color="#4a6fa5")
    ax[1].set_title("Ortalama veri kaybı (%) · ilk 10", loc="left")
    ax[2].axis("off"); ax[2].set_title("Son akış uyarıları (A1)", loc="left")
    satir = [f"{u['sensor_id']}  {u['bas']:%H:%M}  {u['anomali']} anomali" for u in uyari] or ["(henüz uyarı yok — akis_is.py --mongo)"]
    ax[2].text(0, 1, "\n".join(satir), va="top", family="monospace", fontsize=10)
    fig.suptitle(f"IoT sensör panosu · güncellendi {datetime.now():%Y-%m-%d %H:%M:%S}", x=0.01, ha="left")
    fig.tight_layout(); fig.savefig("/kit/kanit/pano.png", dpi=120); plt.close(fig)
    print(f"{datetime.now():%H:%M:%S} pano yenilendi → kanit/pano.png")


while True:
    ciz()
    if a.bir_kez:
        break
    time.sleep(a.aralik)
