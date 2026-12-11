# -*- coding: utf-8 -*-
"""ADIM 8.6 / 13 · İki toplu soruyu cevaplayan grafikler (Z10).

  docker compose exec araclar python analiz/grafikler.py

Girdi: toplu_is.py'nin kanit/ altına yazdığı küçük sonuç dosyaları. Çıktı: kanit/grafik-*.png
Her grafiğin altına konan bulgu cümlesi, verideki sayılardan hesaplanır (elle yazılmaz).
"""
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

K = "/kit/kanit"
plt.rcParams.update({"font.size": 11, "axes.spines.top": False, "axes.spines.right": False})

# ── Grafik 1 · T1: bölge × saat sıcaklık deseni ────────────────────────────
t1 = pd.read_csv(f"{K}/sonuc_t1_bolge_saat.csv")
pv = t1.pivot(index="tr_saat", columns="bolge", values="ort_sicaklik")
fig, ax = plt.subplots(figsize=(10, 5.5))
for b in pv.columns:
    ax.plot(pv.index, pv[b], marker="o", ms=3, lw=1.6, label=b)
ax.set_xlabel("Türkiye saati"); ax.set_ylabel("Ortalama sıcaklık (°C)")
ax.set_xticks(range(0, 24, 2)); ax.grid(axis="y", alpha=.3)
ax.legend(ncol=4, fontsize=9, frameon=False, loc="upper left")
tepe = pv.mean(axis=1).idxmax(); dip = pv.mean(axis=1).idxmin()
genlik = (pv.max() - pv.min())
sicak = pv.mean().idxmax(); soguk = pv.mean().idxmin()
salinim = (f"her bölgede ≈ {genlik.mean():.1f} °C" if genlik.max() - genlik.min() < 0.2
           else f"{genlik.min():.1f}–{genlik.max():.1f} °C")
bulgu1 = (f"Bulgu: bütün bölgelerde sıcaklık saat {tepe:02d}:00 civarında en yüksek, {dip:02d}:00 civarında en düşük; "
          f"günlük salınım {salinim}. En sıcak bölge {sicak} ({pv[sicak].mean():.1f} °C), "
          f"en serin {soguk} ({pv[soguk].mean():.1f} °C).")
ax.set_title("Şekil 1 · Bölgelerin günün saatine göre ortalama sıcaklığı (14 gün)", loc="left", fontsize=12)
fig.text(0.01, 0.01, bulgu1, fontsize=9, wrap=True)
fig.tight_layout(rect=(0, 0.06, 1, 1)); fig.savefig(f"{K}/grafik-1-bolge-saat.png", dpi=150)

# ── Grafik 2 · T2: anomaliler model × saat (ısı haritası) + en çok veri kaybeden sensörler ──
t2 = pd.read_csv(f"{K}/sonuc_t2_anomali_model_saat.csv")
hm = t2.pivot(index="model", columns="tr_saat", values="anomali").reindex(columns=range(24)).fillna(0)
kayip = pd.read_csv(f"{K}/sonuc_t2_sensor_kayip.csv").sort_values("kayip_orani", ascending=False)
fig, (a1, a2) = plt.subplots(1, 2, figsize=(13, 5), gridspec_kw={"width_ratios": [1.6, 1]})
im = a1.imshow(hm.values, aspect="auto", cmap="Reds")
a1.set_yticks(range(len(hm.index)), hm.index); a1.set_xticks(range(0, 24, 2)); a1.set_xlabel("Türkiye saati")
a1.set_title("Anomali sayısı (titreşim > 1,0 g)", loc="left", fontsize=11)
fig.colorbar(im, ax=a1, fraction=.04)
ilk = kayip.head(12).iloc[::-1]
a2.barh(ilk["sensor_id"] + " (" + ilk["model"] + ")", 100 * ilk["kayip_orani"], color="#4a6fa5")
a2.set_xlabel("Veri kaybı (%), ortanca sensöre göre"); a2.set_title("En çok veri kaybeden 12 sensör", loc="left", fontsize=11)
en = t2.sort_values("anomali", ascending=False).iloc[0]
pay = 100 * t2[t2.model == en.model].anomali.sum() / t2.anomali.sum()
yuksek = kayip[kayip.kayip_orani > 0.1]
bulgu2 = (f"Bulgu: anomalilerin %{pay:.0f}'i {en.model} modelinde ve en yoğun saat {int(en.tr_saat):02d}:00 ({int(en.anomali)} olay). "
          f"{len(yuksek)} sensör ortancadan %10'dan fazla veri kaybediyor; en kötüsü {kayip.iloc[0].sensor_id} "
          f"(%{100*kayip.iloc[0].kayip_orani:.1f}).")
fig.suptitle("Şekil 2 · Anomaliler hangi model ve saatte, veri kaybı hangi sensörde?", x=0.01, ha="left", fontsize=12)
fig.text(0.01, 0.01, bulgu2, fontsize=9, wrap=True)
fig.tight_layout(rect=(0, 0.06, 1, 0.95)); fig.savefig(f"{K}/grafik-2-anomali-kayip.png", dpi=150)

with open(f"{K}/bulgular.txt", "w", encoding="utf-8") as f:
    f.write(bulgu1 + "\n" + bulgu2 + "\n")
for i, b in enumerate([bulgu1, bulgu2], 1):
    open(f"{K}/bulgu-{i}.txt", "w", encoding="utf-8").write(b.removeprefix("Bulgu: ")[:1].upper() + b.removeprefix("Bulgu: ")[1:])
print(bulgu1); print(bulgu2)
