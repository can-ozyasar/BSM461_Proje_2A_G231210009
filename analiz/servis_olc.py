# -*- coding: utf-8 -*-
"""ADIM 9 · Servis deposu ölçümü (Z6): erişim desenleri, p50/p99 gecikme, explain (IXSCAN/COLLSCAN).

  docker compose exec araclar python analiz/servis_olc.py
"""
import random, statistics, sys, time
sys.path.insert(0, "/kit/araclar")
import pymongo
from ortak import MONGO_ADRES

sys.path.insert(0, "/kit/analiz")
from olcum import olcum_yaz

db = pymongo.MongoClient(MONGO_ADRES)["iot"]
sensorler = [d["_id"] for d in db.sensor.find({}, {"_id": 1})]
tarihler = sorted(db.sensor_gunluk.distinct("tarih"))
bolgeler = db.sensor_gunluk.distinct("bolge")
r = random.Random(1)


def p(sureler, q):
    s = sorted(sureler)
    return s[min(len(s) - 1, int(q * len(s)))]


def olc(ad, fonk, n=1000):
    for _ in range(50):
        fonk()                                      # ısınma
    sureler = []
    for _ in range(n):
        t0 = time.perf_counter(); fonk(); sureler.append((time.perf_counter() - t0) * 1000)
    olcum_yaz("9", "Z6", f"{ad}_p50", statistics.median(sureler), "ms", tekrar=n)
    olcum_yaz("9", "Z6", f"{ad}_p99", p(sureler, 0.99), "ms", tekrar=n, aciklama="senaryo sınırı p99 ≤ 200 ms")


E1 = lambda: db.sensor.find_one({"_id": r.choice(sensorler)})
E2 = lambda: list(db.sensor_gunluk.find({"bolge": r.choice(bolgeler), "tarih": r.choice(tarihler)})
                  .sort("anomali", -1).limit(10))
E3 = lambda: list(db.uyari.find({}).sort("bit", -1).limit(20))
olc("E1_sensor_karti", E1)
olc("E2_bolge_gun_top10", E2)

# indeksin etkisi: E2'yi indeks yokken ölç, planı kaydet, indeksi geri kur
plan_var = db.sensor_gunluk.find({"bolge": bolgeler[0], "tarih": tarihler[0]}).sort("anomali", -1).limit(10).explain()
db.sensor_gunluk.drop_index("bolge_tarih_anomali")
plan_yok = db.sensor_gunluk.find({"bolge": bolgeler[0], "tarih": tarihler[0]}).sort("anomali", -1).limit(10).explain()
olc("E2_indekssiz", E2, n=300)
db.sensor_gunluk.create_index([("bolge", 1), ("tarih", 1), ("anomali", -1)], name="bolge_tarih_anomali")


def asamalar(pl):
    out, st = [], pl["queryPlanner"]["winningPlan"]
    while st:
        out.append(st.get("stage")); st = st.get("inputStage")
    es = pl.get("executionStats", {})
    return (" → ".join(out), es.get("totalDocsExamined"), es.get("totalKeysExamined"),
            es.get("nReturned"), es.get("executionTimeMillis"))


with open("/kit/kanit/mongo-explain.txt", "w", encoding="utf-8") as f:
    for ad, pl in [("indeksli", plan_var), ("indekssiz", plan_yok)]:
        st, docs, keys, ret, ms = asamalar(pl)
        f.write(f"{ad}: {st} | totalDocsExamined={docs} | totalKeysExamined={keys} | nReturned={ret} | executionTimeMillis={ms}\n")
        olcum_yaz("9", "Z6", f"E2_plan_{ad}", st, "-", aciklama=f"totalDocsExamined={docs}, totalKeysExamined={keys}, nReturned={ret}")
db.uyari.create_index([("bit", -1)])
olcum_yaz("9", "Z6", "uyari_belge", db.uyari.count_documents({}), "belge", aciklama="akış işinin A1 uyarıları")
olc("E3_son_uyarilar", E3)
