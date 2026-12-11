# -*- coding: utf-8 -*-
"""Şekil 0 · doldurulmuş omurga şeması → kanit/mimari.png  (docker compose exec araclar python analiz/mimari.py)"""
import csv, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

uretim_bolum = "48"
if os.path.exists("/kit/kanit/olcumler.csv"):
    with open("/kit/kanit/olcumler.csv", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r.get("olcum") == "uretim_bolum_sayisi":
                uretim_bolum = str(int(float(r["deger"])))

fig, ax = plt.subplots(figsize=(16, 6.2)); ax.set_xlim(0, 16); ax.set_ylim(0, 6.2); ax.axis("off")
R = "#dce6f2"; T = "#fbe5d6"; G = "#e2efda"


def kutu(x, y, w, h, baslik, alt, renk):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.05,rounding_size=0.12", fc=renk, ec="#333", lw=1.2))
    ax.text(x + w / 2, y + h - 0.28, baslik, ha="center", va="top", fontsize=10.5, weight="bold")
    ax.text(x + w / 2, y + h - 0.7, alt, ha="center", va="top", fontsize=8.3, linespacing=1.35)


def ok(x1, y1, x2, y2, yazi="", dy=0.12):
    ax.annotate("", (x2, y2), (x1, y1), arrowprops=dict(arrowstyle="-|>", lw=1.6, color="#333"))
    if yazi:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + dy, yazi, ha="center", fontsize=7.5, color="#444")


y = 3.6; h = 2.3; w = 2.35
kutular = [
    (0.1, "Olay kaynağı", "200 sensör\n(araclar/uretici.py)\nsıcaklık · nem · titreşim", R),
    (2.75, "Toplama", "uretici.py\nconfluent-kafka 2.6.1\nacks=all · idempotent\nanahtar = sensor_id", R),
    (5.4, "Günlük / Kuyruk", f"Kafka 4.0.0 (KRaft)\nkonu 'sensorler'\nkit: 12 bölüm, RF=1\nüretim: {uretim_bolum} bölüm, RF=3", R),
    (8.05, "Akış işleme", "Spark 3.5.3 Structured\nStreaming (akis_is.py)\nA1 kayan 10/1 dk · update\nA2 sabit 1 dk · dedup\nwatermark 2 dk 30 sn", T),
    (10.7, "Servis deposu", "MongoDB 7.0\niot.uyari · iot.sensor\niot.sensor_gunluk\n+ Delta: tablolar/akis_*", G),
    (13.35, "Sunum", "analiz/pano.py\n(matplotlib 3.9)\n30 sn'de bir yenilenir\n+ grafikler (T1, T2)", G),
]
for x, b, a, r in kutular:
    kutu(x, y, w, h, b, a, r)
for i in range(len(kutular) - 1):
    ok(kutular[i][0] + w + 0.05, y + h / 2, kutular[i + 1][0] - 0.05, y + h / 2)
kutu(2.75, 0.3, 3.9, 2.1, "Ham depolama", "SeaweedFS 4.48 (S3 API)\ns3://ham/iot/tarih=…/*.jsonl\n(kit: üretici toplu kipte doğrudan yazar;\nüretim: Kafka → S3 arşiv tüketicisi)", R)
kutu(7.6, 0.3, 4.3, 2.1, "Toplu işleme", "Spark 3.5.3 + Delta Lake 3.2.1 (toplu_is.py)\ntemizle → Delta tablolar/iot (tarih bölümlü)\n→ broadcast join sensorler.csv → T1, T2\n→ MongoDB (a5_servis.py)", T)
ok(1.25, y - 0.05, 2.75, 1.35, "toplu kip")
ok(6.7, 1.35, 7.55, 1.35)
ok(11.95, 1.35, 11.85, y - 0.05, "özetler")
ok(6.55, y - 0.05, 5.6, 2.45, "arşiv (üretim)", dy=0.25)
ax.set_title("Şekil 0 · Doldurulmuş omurga şeması — grup G231210009, Şablon 3 (IoT)", loc="left", fontsize=13)
fig.tight_layout(); fig.savefig("/kit/kanit/mimari.png", dpi=150)
print("✓ kanit/mimari.png")
