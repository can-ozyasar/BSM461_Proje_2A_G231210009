# -*- coding: utf-8 -*-
"""araclar kapsayıcısındaki betikler için olcumler.csv yazıcı (is/ortak_proje.py ile aynı biçim)."""
import csv, os
from datetime import datetime

OLCUM_CSV = "/kit/kanit/olcumler.csv"


def olcum_yaz(adim, bilesen, olcum, deger, birim, tekrar=1, aciklama=""):
    yeni = not os.path.exists(OLCUM_CSV)
    with open(OLCUM_CSV, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["zaman", "adim", "bilesen", "olcum", "deger", "birim", "tekrar", "aciklama"])
        if isinstance(deger, float):
            deger = round(deger, 4)
        w.writerow([datetime.now().isoformat(timespec="seconds"), adim, bilesen, olcum, deger, birim, tekrar, aciklama])
    print(f"  📏 {bilesen} · {olcum}: {deger} {birim}")
