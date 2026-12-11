# -*- coding: utf-8 -*-
"""ADIM 3–4 · Veriyi tanı + ölçek hesabı (Z1) + kirli veri sayımı (Z10).

  docker compose exec spark spark-submit is/a1_tani.py

Ne yapar:
  1. Ham JSON'daki satır sayısı, olay başına ortalama bayt (Z1)
  2. Dört kusurun her birinden sayı ve örnek: eksik alan, boş değer, tekrar, çarpık anahtar (Adım 3.4)
  3. Alanların min/max/yüzdelikleri → veri sözlüğü (kanit/veri_sozlugu.md)
  4. Senaryo kartına göre zarf arkası hacim hesabı (kanit/olcek.md)
"""
import sys
sys.path.insert(0, "/kit/araclar")
from pyspark.sql import functions as F
from ortak_proje import HAM, KANIT, SEMA, olcum_yaz, spark_ac, s3_boyut, donanim
from grup import senaryo

GRUP = __import__("os").environ.get("GRUP", "G231210009")

spark = spark_ac("a1-tani")
spark_cekirdek = spark.sparkContext.defaultParallelism
donanim_bilgi = f"{donanim()}; Spark {spark.sparkContext.master}, driver {spark.conf.get('spark.driver.memory', 'varsayılan')}"
print("Donanım:", donanim_bilgi)
olcum_yaz("3", "ortam", "donanim", donanim_bilgi, "-")
olcum_yaz("3", "ortam", "cekirdek", spark_cekirdek, "çekirdek", aciklama=f"Spark {spark.sparkContext.master} paralel görev sayısı")

# ── 1. Boyut ve satır ──────────────────────────────────────────────────────
bayt, dosya = s3_boyut(spark, HAM)
metin = spark.read.text(HAM)
satir = metin.count()
ort_bayt = metin.select(F.avg(F.length("value"))).first()[0] + 1   # +1: satır sonu
olcum_yaz("3", "Z1", "ham_json_toplam", bayt, "bayt", aciklama=f"{dosya} dosya, s3://ham/iot/")
olcum_yaz("3", "Z1", "ham_satir", satir, "satır")
olcum_yaz("4", "Z1", "olay_basi_json", ort_bayt, "bayt/olay", aciklama="UTF-8 JSON satırı + satır sonu (ortalama)")

# ── 2. Kusurlar ────────────────────────────────────────────────────────────
ham = spark.read.schema(SEMA).json(HAM)
alanlar = [f.name for f in SEMA.fields if f.name != "olay_zamani"]
# eksik alan (anahtar hiç yok) ile boş değer (anahtar var, değeri null) JSON metninden ayırt edilir
kusur = metin.select(
    *[F.sum(F.when(~F.col("value").contains(f'"{a}"'), 1).otherwise(0)).alias(f"eksik_{a}") for a in alanlar],
    *[F.sum(F.when(F.col("value").contains(f'"{a}": null'), 1).otherwise(0)).alias(f"bos_{a}") for a in alanlar],
).first().asDict()
eksik = sum(v for k, v in kusur.items() if k.startswith("eksik_"))
bos = sum(v for k, v in kusur.items() if k.startswith("bos_"))
for k, v in kusur.items():
    if v:
        olcum_yaz("6", "Z10", k, v, "kayıt")
olcum_yaz("6", "Z10", "eksik_alanli_kayit", eksik, "kayıt", aciklama=f"%{100*eksik/satir:.3f}")
olcum_yaz("6", "Z10", "bos_degerli_kayit", bos, "kayıt", aciklama=f"%{100*bos/satir:.3f}")

tekrar = satir - metin.distinct().count()
olcum_yaz("6", "Z10", "tekrar_eden_satir", tekrar, "satır", aciklama="birebir aynı JSON satırı (fazla kopya sayısı)")
olcum_yaz("6", "Z10", "temiz_olmayan_toplam", eksik + bos + tekrar, "kayıt", aciklama="eksik + boş + tekrar")

print("\nÖrnek kusurlu kayıtlar:")
metin.filter(F.col("value").contains("null") | ~F.col("value").contains('"bolge"')).show(3, truncate=False)

# ── 3. Veri sözlüğü ────────────────────────────────────────────────────────
olay = ham.withColumn("ts", F.to_timestamp("olay_zamani"))
ozet = olay.select(
    F.min("ts").alias("ilk"), F.max("ts").alias("son"),
    F.countDistinct("sensor_id").alias("sensor"), F.countDistinct("bolge").alias("bolge"),
    *[F.expr(f"percentile_approx({c}, array(0.0, 0.01, 0.5, 0.99, 0.999, 1.0))").alias(c)
      for c in ["sicaklik", "nem", "titresim"]],
).first()
olcum_yaz("3", "veri", "farkli_sensor", ozet["sensor"], "sensör")
olcum_yaz("3", "veri", "zaman_araligi", f"{ozet['ilk']} → {ozet['son']}", "-")
for c in ["sicaklik", "nem", "titresim"]:
    olcum_yaz("3", "veri", f"{c}_yuzdelik_0_1_50_99_99.9_100", " / ".join(str(x) for x in ozet[c]), "-")

ornek = ham.dropna().first().asDict()
satirlar = [
    "| Alan | Tip | Anlamı | Örnek | Ölçülen aralık / not |", "|---|---|---|---|---|",
    f"| olay_zamani | ISO-8601 metin (UTC) → timestamp | Ölçümün sensörde alındığı an (olay zamanı) | {ornek['olay_zamani']} | {ozet['ilk']} → {ozet['son']} |",
    f"| sensor_id | metin | Sensör kimliği (Kafka anahtarı) | {ornek['sensor_id']} | {ozet['sensor']} farklı değer |",
    f"| bolge | metin | Sensörün coğrafi bölgesi | {ornek['bolge']} | {ozet['bolge']} farklı değer |",
    f"| sicaklik | double, °C | Sıcaklık | {ornek['sicaklik']} | yüzdelik 0/1/50/99/99,9/100: {ozet['sicaklik']} |",
    f"| nem | double, % | Bağıl nem | {ornek['nem']} | yüzdelik: {ozet['nem']} |",
    f"| titresim | double, g | Titreşim | {ornek['titresim']} | yüzdelik: {ozet['titresim']} |",
    "", "Boyut tablosu `s3://ham/boyut/iot/sensorler.csv`: sensor_id, bolge, model, kurulum_yili (200 satır).",
]
open(f"{KANIT}/veri_sozlugu.md", "w", encoding="utf-8").write("\n".join(satirlar) + "\n")

# ── 4. Çarpık anahtar: anahtar başına en büyük pay ─────────────────────────
for anahtar in ["sensor_id", "bolge"]:
    dag = olay.groupBy(anahtar).count()
    m = dag.agg(F.max("count"), F.min("count"), F.avg("count")).first()
    olcum_yaz("3", "Z3", f"{anahtar}_en_buyuk_pay", 100 * m[0] / satir, "%",
              aciklama=f"en büyük {m[0]} · en küçük {m[1]} · ortalama {m[2]:.0f} olay")

# ── 5. Ölçek (Z1): senaryo kartı × ölçülen bayt ────────────────────────────
s = senaryo(GRUP, "iot")
gunluk_olay = s["hiz"] * 86400
gunluk_gb = gunluk_olay * ort_bayt / 1e9
saklanan_gb = gunluk_gb * s["saklama_gun"]
tepe = s["hiz"] * s["tepe_carpan"]
tepe_mb_s = tepe * ort_bayt / 1e6
olcum_yaz("4", "Z1", "gunluk_olay", gunluk_olay, "olay/gün", aciklama=f"{s['hiz']} olay/s × 86.400 (kart)")
olcum_yaz("4", "Z1", "gunluk_ham_json", gunluk_gb, "GB/gün (10^9)")
olcum_yaz("4", "Z1", "saklanan_ham_json", saklanan_gb, "GB (10^9)", aciklama=f"× {s['saklama_gun']} gün saklama, 1 kopya")
olcum_yaz("4", "Z1", "tepe_hiz", tepe, "olay/s", aciklama=f"× {s['tepe_carpan']} tepe çarpanı")
olcum_yaz("4", "Z1", "tepe_giris_bant", tepe_mb_s, "MB/s")
for kat in (10, 100):
    olcum_yaz("4", "Z1", f"saklanan_ham_json_{kat}x", saklanan_gb * kat, "GB (10^9)")
def tr(v, b=0):
    return f"{v:,.{b}f}".replace(",", "§").replace(".", ",").replace("§", ".")


open(f"{KANIT}/olcek.md", "w", encoding="utf-8").write(f"""**Tablo · Zarf arkası hacim hesabı** (otomatik: is/a1_tani.py; GB = 10^9 bayt)

| Büyüklük | Değer | Kaynak |
|---|---|---|
| Ortalama hız | {tr(s['hiz'])} olay/s | senaryo kartı |
| Tepe yük | {tr(tepe)} olay/s ({s['tepe_carpan']}×) | senaryo kartı |
| Olay başına bayt (JSON) | {tr(ort_bayt, 1)} B | ölçüldü: {tr(satir)} satır (s3://ham/iot/) |
| Günlük olay | {tr(gunluk_olay)} | hız × 86.400 |
| Günlük ham JSON | {tr(gunluk_gb, 1)} GB | günlük olay × bayt |
| {s['saklama_gun']} gün saklanan ham JSON (1 kopya) | {tr(saklanan_gb / 1000, 1)} TB | × saklama süresi |
| Aynısı 3 kopyayla (üretim) | {tr(3 * saklanan_gb / 1000, 1)} TB | × 3 |
| Tepe giriş bant genişliği | {tr(tepe_mb_s, 1)} MB/s | tepe × bayt |
| 10× veri (30 gün, 1 kopya) | {tr(10 * saklanan_gb / 1000, 1)} TB | |
| 100× veri (30 gün, 1 kopya) | {tr(100 * saklanan_gb / 1000, 1)} TB | |
""")
print("\n✓ kanit/veri_sozlugu.md ve kanit/olcek.md yazıldı")
spark.stop()
