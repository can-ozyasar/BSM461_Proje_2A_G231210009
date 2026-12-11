# -*- coding: utf-8 -*-
"""Rapor üretici: rapor/sablon.md ve rapor/sunum_sablon.md içindeki {{ölçüm}} yerlerini kanit/olcumler.csv'den
doldurur → rapor/rapor.md, rapor/sunum.md

  docker compose exec araclar python analiz/rapor_uret.py

Yer tutucular:
  {{ad}}            ölçümün son değeri (aynı ad birden çok kez ölçüldüyse EN SON satır)
  {{ad|n}}          binlik ayraçlı tamsayı          {{ad|1}} {{ad|2}}  ondalık basamak
  {{ad|mb}}         bayt → MB (10^6)                {{ad|tb}}         GB → TB
  {{ad|aciklama}}   o satırın açıklama sütunu
  {{=ifade|1}}      ölçüm adlarıyla hesap, ör. {{=saklanan_ham_json/json_parquet_oran_zstd/1000|1}}
  {{dosya:yol}}     kanit/ altındaki bir metin dosyasının içeriği (kod bloğu olarak)
  {{metin:yol}}     aynısı, ama Markdown olarak (tablo vb.)
Ölçülmemiş bir ad «ÖLÇÜLMEDİ: ad» olarak kalır — raporda ölçülmemiş sayı bırakmayın (yönerge 9.4).
"""
import csv, os, re

KOK = "/kit"
olc = {}
with open(f"{KOK}/kanit/olcumler.csv", encoding="utf-8") as f:
    for r in csv.DictReader(f):
        olc[r["olcum"]] = r                         # son satır kazanır


def sayi(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def tr(v, basamak):
    s = f"{v:,.{basamak}f}"
    return s.replace(",", "§").replace(".", ",").replace("§", ".")


def doldur(m):
    ad, _, bicim = m.group(1).partition("|")
    if ad.startswith("="):                        # {{=ifade|biçim}}: ölçümlerden hesap
        ortam = {k: sayi(r["deger"]) for k, r in olc.items() if sayi(r["deger"]) is not None}
        try:
            v = eval(ad[1:], {"__builtins__": {}}, ortam)
        except NameError as e:
            return f"«ÖLÇÜLMEDİ: {e}»"
        return tr(v, 0 if bicim == "n" else (int(bicim) if bicim.isdigit() else 2))
    if ad.startswith("metin:"):
        yol = os.path.join(KOK, ad[6:])
        if not os.path.exists(yol):
            return f"«DOSYA YOK: {ad[6:]}»"
        return open(yol, encoding="utf-8").read().rstrip().replace("\n", "\n   " if ad.endswith("bulgular.txt") else "\n")
    if ad.startswith("dosya:"):
        yol = os.path.join(KOK, ad[6:])
        if not os.path.exists(yol):
            return f"«DOSYA YOK: {ad[6:]}»"
        return "```\n" + open(yol, encoding="utf-8").read().rstrip() + "\n```"
    if ad not in olc:
        return f"«ÖLÇÜLMEDİ: {ad}»"
    r = olc[ad]
    if bicim == "aciklama":
        return r["aciklama"]
    v = sayi(r["deger"])
    if v is None:
        return r["deger"]
    if bicim == "n":
        return tr(v, 0)
    if bicim in ("1", "2", "3"):
        return tr(v, int(bicim))
    if bicim == "mb":
        return tr(v / 1e6, 1)
    if bicim == "tb":
        return tr(v / 1000, 1)
    return tr(v, 0) if v == int(v) else tr(v, 2)


for giris, cikis in [("rapor/sablon.md", "rapor/rapor.md"), ("rapor/sunum_sablon.md", "rapor/sunum.md")]:
    sablon = open(f"{KOK}/{giris}", encoding="utf-8").read()
    cikti = re.sub(r"\{\{([^}]+)\}\}", doldur, sablon)
    open(f"{KOK}/{cikis}", "w", encoding="utf-8").write(cikti)
    eksik = sorted(set(re.findall(r"«ÖLÇÜLMEDİ: ([^»]+)»", cikti)))
    print(f"✓ {cikis} yazıldı")
    if eksik:
        print("⚠️  ölçülmemiş yer tutucular:", ", ".join(eksik))
