# -*- coding: utf-8 -*-
"""araclar kapsayıcısındaki betikler için olcumler.csv yazıcı (is/ortak_proje.py ile aynı biçim)."""
import csv, fcntl, os
from datetime import datetime

OLCUM_CSV = "/kit/kanit/olcumler.csv"


def olcum_yaz(adim, bilesen, olcum, deger, birim, tekrar=1, aciklama=""):
    os.makedirs(os.path.dirname(OLCUM_CSV), exist_ok=True)
    with open(OLCUM_CSV, "a+", newline="", encoding="utf-8") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        f.seek(0, os.SEEK_END)
        yeni = f.tell() == 0
        w = csv.writer(f)
        if yeni:
            w.writerow(["zaman", "adim", "bilesen", "olcum", "deger", "birim", "tekrar", "aciklama"])
        if isinstance(deger, float):
            deger = round(deger, 4)
        w.writerow([datetime.now().isoformat(timespec="seconds"), adim, bilesen, olcum, deger, birim, tekrar, aciklama])
        f.flush()
        fcntl.flock(f, fcntl.LOCK_UN)
    print(f"  📏 {bilesen} · {olcum}: {deger} {birim}")
