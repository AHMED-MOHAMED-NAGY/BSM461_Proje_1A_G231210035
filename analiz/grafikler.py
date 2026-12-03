# -*- coding: utf-8 -*-
"""GRAFİKLER — Şablon 1 · Z10 (Adım 8.6): toplu hattın küçük sonuçlarından (analiz/veri/*.csv) grafik çizer.

Önce: spark-submit is/toplu_log.py (CSV'leri analiz/veri/ altına yazar).
Çalıştırma (araclar kapsayıcısında matplotlib yok — Dockerfile'a ekleyin, bkz. README):
  docker compose exec araclar python analiz/grafikler.py
Çıktı: analiz/grafik-*.png + ekrana her grafik için "bulgu taslağı" (sayılar SİZİN verinizden hesaplanır;
cümleyi siz yazın — yönerge: her grafiğin altında bir cümlelik bulgu).
"""
import csv
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

KLASOR = os.path.dirname(os.path.abspath(__file__))
VERI = os.path.join(KLASOR, "veri")

SERI = "#2a78d6"           # tek seri: tek renk (lejant gerekmez, başlık seriyi adlandırır)
VURGU = "#0b0b0b"
IKINCIL = "#52514e"
IZGARA = "#e4e3df"

plt.rcParams.update({
    "font.size": 10, "axes.edgecolor": IZGARA, "axes.labelcolor": IKINCIL, "xtick.color": IKINCIL,
    "ytick.color": IKINCIL, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": IZGARA, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "figure.dpi": 150, "savefig.bbox": "tight",
})


def oku(ad):
    with open(os.path.join(VERI, ad), encoding="utf-8") as f:
        return list(csv.DictReader(f))


def kaydet(fig, ad):
    yol = os.path.join(KLASOR, ad)
    fig.savefig(yol)
    plt.close(fig)
    print(f"  🖼  analiz/{ad}")


def baslik(ax, metin, alt):
    ax.set_title(metin, loc="left", fontsize=12, color=VURGU, pad=18)
    ax.text(0, 1.02, alt, transform=ax.transAxes, fontsize=9, color=IKINCIL)


# ── Grafik 1 — T1: saat başına ortalama istek ──────────────────────────────
t1 = sorted(oku("t1_saatlik_trafik.csv"), key=lambda r: int(r["tr_saat"]))
saat = [int(r["tr_saat"]) for r in t1]
istek = [float(r["gunluk_ort_istek"]) for r in t1]
fig, ax = plt.subplots(figsize=(8, 3.6))
ax.bar(saat, istek, color=SERI, width=0.8)
tepe = max(range(len(istek)), key=istek.__getitem__)
ax.annotate(f"{istek[tepe]:,.0f}", (saat[tepe], istek[tepe]), textcoords="offset points", xytext=(0, 4),
            ha="center", fontsize=9, color=VURGU)
ax.set_xticks(range(0, 24, 2))
ax.set_xlabel("Saat (Türkiye saati)")
ax.set_ylabel("Günlük ortalama istek")
ax.grid(axis="x", visible=False)
baslik(ax, "Şekil 1 — Günün saatine göre trafik", "Bir günde o saatte gelen ortalama istek sayısı")
kaydet(fig, "grafik-1-saatlik-trafik.png")
dip = min(range(len(istek)), key=istek.__getitem__)
print(f"     bulgu taslağı: en yoğun saat {saat[tepe]:02d}:00 ({istek[tepe]:,.0f} istek/gün), en sakin "
      f"{saat[dip]:02d}:00 ({istek[dip]:,.0f}) → tepe ÷ dip = {istek[tepe] / max(istek[dip], 1):.1f}")

# ── Grafik 1b — T1: haftanın gününe göre günlük ortalama istek ─────────────
if os.path.exists(os.path.join(VERI, "t1_haftagunu_trafik.csv")):
    GUN = ["Pzt", "Sal", "Çar", "Per", "Cum", "Cmt", "Paz"]
    tg = sorted(oku("t1_haftagunu_trafik.csv"), key=lambda r: int(r["tr_gun"]))
    gunler = [GUN[int(r["tr_gun"]) - 1] for r in tg]
    g_istek = [float(r["gunluk_ort_istek"]) for r in tg]
    fig, ax = plt.subplots(figsize=(6, 3.4))
    ax.bar(gunler, g_istek, color=SERI, width=0.6)
    ax.set_ylabel("Günlük ortalama istek")
    ax.grid(axis="x", visible=False)
    baslik(ax, "Şekil 1b — Haftanın gününe göre trafik", "O gün (Türkiye saati) gelen ortalama istek sayısı")
    kaydet(fig, "grafik-1b-haftagunu-trafik.png")
    print(f"     bulgu taslağı: en yoğun gün {gunler[g_istek.index(max(g_istek))]} ({max(g_istek):,.0f}), en sakin "
          f"{gunler[g_istek.index(min(g_istek))]} ({min(g_istek):,.0f}) → fark %"
          f"{100 * (max(g_istek) - min(g_istek)) / max(min(g_istek), 1):.1f}")

# ── Grafik 2 — T1: saat başına 5xx oranı (A1 alarm eşiğinin dayanağı) ───────
oran = [100 * float(r["oran_5xx"]) for r in t1]
fig, ax = plt.subplots(figsize=(8, 3.6))
ax.plot(saat, oran, color=SERI, linewidth=2, marker="o", markersize=4)
ax.set_xticks(range(0, 24, 2))
ax.set_ylim(bottom=0)
ax.set_xlabel("Saat (Türkiye saati)")
ax.set_ylabel("5xx oranı (%)")
baslik(ax, "Şekil 2 — Saate göre 5xx hata oranı", "Bütün günlerin o saatindeki isteklerinin yüzde kaçı 5xx döndü")
kaydet(fig, "grafik-2-saatlik-5xx-orani.png")
sirali = sorted(oran)
print(f"     bulgu taslağı: ortanca saat %{sirali[len(sirali) // 2]:.1f}, en yüksek saat %{max(oran):.1f} "
      f"({saat[oran.index(max(oran))]:02d}:00) → akış alarm eşiğini bu NORMAL düzeye göre gerekçelendirin")

# ── Grafik 3 — T2: en çok 5xx üreten yollar ────────────────────────────────
t2 = sorted(oku("t2_yol_ozet.csv"), key=lambda r: int(r["hata_5xx"]))[-12:]
yollar = [r["yol_kalip"] for r in t2]
hata = [int(r["hata_5xx"]) for r in t2]
fig, ax = plt.subplots(figsize=(8, 4.2))
ax.barh(yollar, hata, color=SERI, height=0.7)
ax.annotate(f"{hata[-1]:,}", (hata[-1], len(hata) - 1), textcoords="offset points", xytext=(4, 0),
            va="center", fontsize=9, color=VURGU)
ax.set_xlabel("5xx yanıt sayısı (toplu verinin tamamı)")
ax.grid(axis="y", visible=False)
baslik(ax, "Şekil 3 — En çok 5xx hatası üreten yollar", "Yol kalıbı: /urun/123 → /urun/{id}")
kaydet(fig, "grafik-3-hata-yollari.png")
tum_hata = sum(int(r["hata_5xx"]) for r in oku("t2_yol_ozet.csv"))
print(f"     bulgu taslağı: {yollar[-1]} bütün 5xx'lerin %{100 * hata[-1] / max(tum_hata, 1):.1f}'ini üretiyor; "
      f"oranlara da bakın (t2_yol_ozet.csv: oran_5xx) — çok istek alan yol çok hata da üretir")

# ── Grafik 4 — T2: kurum türüne göre bot oranı ─────────────────────────────
t3 = sorted(oku("t2_bot_kurum.csv"), key=lambda r: -float(r["bot_orani"] or 0))
kurum = [r["kurum_turu"] for r in t3]
bot = [100 * float(r["bot_orani"] or 0) for r in t3]
fig, ax = plt.subplots(figsize=(6, 3.4))
konum = list(range(len(kurum)))           # metin x değeriyle annotate bu matplotlib sürümünde hata veriyor
ax.bar(konum, bot, color=SERI, width=0.6)
for x, y in zip(konum, bot):
    ax.annotate(f"%{y:.1f}", (x, y), textcoords="offset points", xytext=(0, 4), ha="center", fontsize=9,
                color=VURGU)
ax.set_xticks(konum, kurum)
ax.set_ylabel("Bot trafiği (%)")
ax.grid(axis="x", visible=False)
baslik(ax, "Şekil 4 — IP'nin kurum türüne göre bot oranı", "ip_bilgisi.csv ile birleştirilmiş istekler")
kaydet(fig, "grafik-4-bot-kurum.png")
print(f"     bulgu taslağı: bot oranı en yüksek kurum türü '{kurum[0]}' (%{bot[0]:.1f}), en düşük "
      f"'{kurum[-1]}' (%{bot[-1]:.1f})")

# ── Grafik 5 — T2: trafiği kim üretiyor? En çok istek yapan IP'lerin birikimli payı ──
if os.path.exists(os.path.join(VERI, "t2_ip_ilk50.csv")):
    ipler = oku("t2_ip_ilk50.csv")
    toplam = sum(int(r["istek"]) for r in t1)          # bütün istekler (T1'in saat toplamı)
    birikimli, s = [], 0
    for r in ipler:
        s += int(r["istek"])
        birikimli.append(100 * s / toplam)
    sira = list(range(1, len(birikimli) + 1))
    fig, ax = plt.subplots(figsize=(8, 3.6))
    ax.plot(sira, birikimli, color=SERI, linewidth=2, marker="o", markersize=3)
    for k in (1, 5, 20):
        if k <= len(birikimli):
            ax.annotate(f"ilk {k}: %{birikimli[k - 1]:.1f}", (k, birikimli[k - 1]), textcoords="offset points",
                        xytext=(6, -12), fontsize=9, color=VURGU)
    ax.set_ylim(0, 100)
    ax.set_xlabel("En çok istek yapan IP sayısı (ip_takma)")
    ax.set_ylabel("Bütün isteklerin payı (%)")
    baslik(ax, "Şekil 5 — Trafiği kim üretiyor?", "En çok istek yapan IP'lerin birikimli trafik payı")
    kaydet(fig, "grafik-5-ip-payi.png")
    print(f"     bulgu taslağı: ilk 1 IP %{birikimli[0]:.1f}, ilk 20 IP (= IP'lerin %1'i) "
          f"%{birikimli[min(19, len(birikimli) - 1)]:.1f} — trafik birkaç IP'de toplanmış")
