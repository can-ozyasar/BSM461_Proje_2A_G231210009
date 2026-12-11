# -*- coding: utf-8 -*-
"""ADIM 9 · Servis deposu (Z6): toplu sonuçları MongoDB'ye yükler.

  docker compose --profile servis up -d
  docker compose exec spark pip install pymongo==4.10.1      # (calistir.sh bunu kendisi yapar)
  docker compose exec spark spark-submit is/a5_servis.py

Veri modeli (erişim deseni tablosuna göre — rapor 9. bölüm):
  sensor_gunluk  _id = "<sensor_id>|<tarih>"   bir sensörün bir günlük özeti (REFERANS: sensor_id ile)
                 indeks {bolge:1, tarih:1, anomali:-1}  → E2 "bölgede bugün en çok anomali veren 10 sensör"
  sensor         _id = "<sensor_id>"           sensör kartı: model, bölge, kurulum yılı + son 30 günün özeti GÖMÜLÜ
                                               (dizi $slice ile 30 elemanda sınırlı → 16 MiB sınırına asla yaklaşmaz)
                                               → E1 "sensör sağlık kartı" tek okumada
  uyari          _id = "<sensor_id>|<pencere başı>"   akış işinin A1 uyarıları (akis_is.py --mongo)
Yükleme idempotent: her belge _id ile upsert edilir; iş iki kez çalışsa da sonuç aynı.
"""
import pymongo
from pyspark.sql import functions as F
from ortak_proje import BOYUT, TABLO, TITRESIM_ESIK, olcum_yaz, spark_ac

spark = spark_ac("a5-servis")
t = spark.read.format("delta").load(TABLO)
s = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT)
gunluk = (t.groupBy("sensor_id", "tarih")
           .agg(F.count("*").alias("olay"),
                F.sum(F.when(F.col("titresim") > TITRESIM_ESIK, 1).otherwise(0)).alias("anomali"),
                F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
                F.max("sicaklik").alias("en_yuksek_sicaklik"))
           .join(s.select("sensor_id", "bolge", "model"), "sensor_id"))
ort = gunluk.groupBy("tarih").agg(F.expr("percentile_approx(olay, 0.5)").alias("ortanca"))
gunluk = gunluk.join(ort, "tarih").withColumn("kayip_orani", F.round(1 - F.col("olay") / F.col("ortanca"), 4)).drop("ortanca")
satirlar = [r.asDict() for r in gunluk.collect()]          # 200 sensör × 14 gün = 2.800 satır
sensor_satir = [r.asDict() for r in s.collect()]

db = pymongo.MongoClient("mongodb://mongo:27017")["iot"]
islem = []
for r in satirlar:
    r["tarih"] = r["tarih"].isoformat()
    islem.append(pymongo.UpdateOne({"_id": f"{r['sensor_id']}|{r['tarih']}"}, {"$set": r}, upsert=True))
sonuc = db.sensor_gunluk.bulk_write(islem)
db.sensor_gunluk.create_index([("bolge", 1), ("tarih", 1), ("anomali", -1)], name="bolge_tarih_anomali")

gun = {}
for r in sorted(satirlar, key=lambda x: x["tarih"]):
    gun.setdefault(r["sensor_id"], []).append({k: r[k] for k in ("tarih", "olay", "anomali", "ort_sicaklik", "kayip_orani")})
islem = []
for s_ in sensor_satir:
    sid = s_["sensor_id"]
    islem.append(pymongo.UpdateOne({"_id": sid}, {
        "$set": {"bolge": s_["bolge"], "model": s_["model"], "kurulum_yili": s_["kurulum_yili"],
                 "son_gunler": gun.get(sid, [])[-30:]}}, upsert=True))
db.sensor.bulk_write(islem)
olcum_yaz("9", "Z6", "mongo_sensor_gunluk_belge", db.sensor_gunluk.count_documents({}), "belge",
          aciklama=f"upsert: {sonuc.upserted_count} yeni, {sonuc.modified_count} güncellenen")
olcum_yaz("9", "Z6", "mongo_sensor_belge", db.sensor.count_documents({}), "belge")
boyut = db.command("collstats", "sensor")
olcum_yaz("9", "Z6", "mongo_sensor_ort_belge", boyut["avgObjSize"], "bayt", aciklama="16 MiB sınırının çok altında")
spark.stop()
