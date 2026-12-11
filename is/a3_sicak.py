# -*- coding: utf-8 -*-
"""ADIM 7 · Bölüm anahtarı ve sıcak nokta (Z3) + idempotentlik.

  docker compose exec spark spark-submit is/a3_sicak.py

Her aday anahtar için:  en büyük anahtarın payı ve 8 bölüme hash ile dağıtınca "en dolu ÷ ortalama".
(H03: oran > 1,5 ise sıcak nokta var.) Sıcak çıkan anahtara tuzlama uygulanır, önce/sonra ölçülür.
Ayrıca üreticinin bilerek tekrarladığı olaylar sayılır ve tekrar ayıklanmadan bir toplamın ne kadar
şiştiği gösterilir.
"""
import time
from pyspark.sql import functions as F
from ortak_proje import HAM, SEMA, olc, olcum_yaz, spark_ac

BOLUM = 8
spark = spark_ac("a3-sicak")
olay = (spark.read.schema(SEMA).json(HAM)
        .withColumn("ts", F.to_timestamp("olay_zamani"))
        .withColumn("saat", F.hour("ts"))
        .dropna(subset=["sensor_id", "bolge"]))
olay.cache().count()
toplam = olay.count()


def dagilim(df, anahtar_ifade, ad):
    b = (df.select(F.pmod(F.hash(anahtar_ifade), F.lit(BOLUM)).alias("b"))
           .groupBy("b").count().collect())
    sayilar = [r["count"] for r in b] + [0] * (BOLUM - len(b))
    oran = max(sayilar) / (sum(sayilar) / BOLUM)
    dolu = sum(1 for s in sayilar if s > 0)
    return oran, dolu


for anahtar in ["sensor_id", "bolge", "tarih", "saat"]:
    en_buyuk = olay.groupBy(anahtar).count().agg(F.max("count")).first()[0]
    farkli = olay.select(anahtar).distinct().count()
    oran, dolu = dagilim(olay, F.col(anahtar), anahtar)
    olcum_yaz("7", "Z3", f"{anahtar}_farkli_deger", farkli, "değer")
    olcum_yaz("7", "Z3", f"{anahtar}_en_buyuk_pay", 100 * en_buyuk / toplam, "%")
    olcum_yaz("7", "Z3", f"{anahtar}_en_dolu_bolum_ort_orani", oran, "kat",
              aciklama=f"hash mod {BOLUM}; dolu bölüm {dolu}/{BOLUM}" + (" · SICAK NOKTA (>1,5)" if oran > 1.5 else ""))

# ── Tuzlama: bolge'ye göre gruplamada sıcak nokta (7 farklı değer → 8 bölüm) ──
# Tuz: sensor_id'nin hash'inden 0..7 (belirlenimci — H05: rastgele sayı kullanmayın)
tuzlu = F.concat_ws("#", F.col("bolge"), F.pmod(F.hash("sensor_id"), F.lit(BOLUM)).cast("string"))
oran_once, _ = dagilim(olay, F.col("bolge"), "bolge")
oran_sonra, _ = dagilim(olay, tuzlu, "bolge#tuz")
olcum_yaz("7", "Z3", "bolge_tuzlama_once", oran_once, "kat", aciklama="en dolu ÷ ortalama")
olcum_yaz("7", "Z3", "bolge_tuzlama_sonra", oran_sonra, "kat", aciklama="anahtar = bolge#(hash(sensor_id) mod 8)")

# Süre etkisi: bölge başına ortanca sıcaklık (ortanca birleşmeli değil → kısmi toplama yok, bütün satırlar shuffle olur)
spark.conf.set("spark.sql.shuffle.partitions", BOLUM)
spark.conf.set("spark.sql.adaptive.enabled", "false")      # AQE bölüm birleştirmesi ölçümü bozmasın


def tuzsuz():
    olay.repartition(BOLUM, "bolge").groupBy("bolge").agg(F.expr("percentile_approx(sicaklik, 0.5)")).collect()


def tuzlu_is():
    (olay.withColumn("anahtar", tuzlu).repartition(BOLUM, "anahtar")
         .groupBy("bolge").agg(F.expr("percentile_approx(sicaklik, 0.5)")).collect())


med1, e1, _ = olc(tuzsuz)
med2, e2, _ = olc(tuzlu_is)
olcum_yaz("7", "Z3", "bolge_ortanca_sure_tuzsuz", med1, "s", tekrar=3, aciklama=f"en iyi {e1:.2f} s")
olcum_yaz("7", "Z3", "bolge_ortanca_sure_tuzlu", med2, "s", tekrar=3, aciklama=f"en iyi {e2:.2f} s")

# ── İdempotentlik: tekrar eden olaylar ─────────────────────────────────────
tekil = olay.dropDuplicates(["sensor_id", "olay_zamani", "bolge", "sicaklik", "nem", "titresim"]).count()
anahtar_tekil = olay.dropDuplicates(["sensor_id", "olay_zamani"]).count()
olcum_yaz("7", "Z3", "tekrar_olay", toplam - tekil, "olay", aciklama="bütün alanları aynı olan fazla kopya")
olcum_yaz("7", "Z3", "ayni_anahtar_farkli_olcum", tekil - anahtar_tekil, "olay",
          aciklama="(sensor_id, olay_zamani) aynı ama ölçüm farklı — yalnızca bu ikiliyle ayıklasaydık silinecek GERÇEK olay")
olcum_yaz("7", "Z3", "tekrarsiz_sayim_sapmasi", 100 * (toplam - tekil) / tekil, "%",
          aciklama="tekrar ayıklanmasa olay sayısı bu kadar fazla çıkardı")
spark.stop()
