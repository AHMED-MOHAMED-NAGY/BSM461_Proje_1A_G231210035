# -*- coding: utf-8 -*-
"""MİMARİ ŞEMA — Z0 (Adım 15): omurga şemasının bizim sistemimiz için doldurulmuş hâli → kanit/mimari.png

  docker compose exec araclar python analiz/mimari_sema.py

Kutu = bileşen + sürüm (kanit/surumler.txt) + temel ayar. Oklardaki numaralar raporun Bölüm 3'teki garanti
tablosunun satırlarıdır. Sunum bu şemayla başlar.
"""
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Circle, FancyArrowPatch, FancyBboxPatch

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CIKTI = os.path.join(KOK, "kanit", "mimari.png")

AKIS, TOPLU, ORTAK = "#dbe8f7", "#fbe6cf", "#e7e6e1"
CIZGI, YAZI, IKINCIL = "#3d3c38", "#0b0b0b", "#52514e"
W, H = 3.0, 1.55

KUTULAR = {   # ad: (x, y, renk, başlık, satırlar)
    "kaynak": (1.7, 4.3, ORTAK, "Olay kaynağı", ["araclar/uretici.py (Python 3.12)",
                                                 "kart: 300 olay/s, tepe ×4", "kitte --hiz 50 · grup G231210035"]),
    "toplama": (5.0, 6.4, AKIS, "Toplama", ["confluent-kafka 2.6.1 üreticisi",
                                            "acks=all · idempotent", "anahtar = ip"]),
    "kuyruk": (8.7, 6.4, AKIS, "Günlük / kuyruk", ["Apache Kafka 4.0.0 (KRaft)",
                                                  "web-loglari: 3 bölüm, 3 gün", "alarmlar · yavas_yollar: 1 bölüm"]),
    "akis": (12.4, 6.4, AKIS, "Akış işleme", ["Spark 3.5.3 Structured Streaming",
                                              "A1 uyarı ≤ 5 s · A2 anlık + kesin", "watermark 2 dk · checkpoint"]),
    "ham": (5.0, 2.2, TOPLU, "Ham depolama", ["SeaweedFS 4.48 (S3)",
                                             "s3://ham/log/tarih=… (JSON)", "saklama 1095 gün"]),
    "toplu": (8.7, 2.2, TOPLU, "Toplu işleme", ["Spark 3.5.3 + Delta Lake 3.2.1",
                                               "Parquet zstd · broadcast join", "T1 · T2 · KVKK (ip_ag, ip_takma)"]),
    "servis": (12.4, 2.2, ORTAK, "Servis deposu", ["MongoDB 7.0.48 (yol × gün)",
                                                   "Elasticsearch 8.15.3 (web-loglari)", "Delta tabloları (A1, A2)"]),
    "sunum": (16.0, 4.3, ORTAK, "Sunum", ["Kibana 8.15.3 panosu",
                                          "arama + toplama sorguları", "grafikler (matplotlib 3.9.2)"]),
}

OKLAR = [   # (kaynak, hedef, numara, etiket, kesikli mi, eğrilik)
    ("kaynak", "toplama", 1, "olaylar", False, 0.0),
    ("toplama", "kuyruk", 2, "", False, 0.0),
    ("kuyruk", "akis", 3, "", False, 0.0),
    ("akis", "servis", 4, "A1, A2 → Delta", False, 0.0),
    ("akis", "kuyruk", 5, "alarm, anlık A2 → Kafka", True, 0.35),
    ("kaynak", "ham", 6, "14 gün · 3 M olay", False, 0.0),
    ("ham", "toplu", 7, "", False, 0.0),
    ("toplu", "servis", 8, "özet → MongoDB, olaylar → ES", False, 0.0),
    ("servis", "sunum", 9, "", False, 0.0),
]


def kenar(ad, hedef):
    """Kutunun hedefe bakan kenarındaki nokta."""
    x, y = KUTULAR[ad][:2]
    hx, hy = KUTULAR[hedef][:2]
    dx, dy = hx - x, hy - y
    if abs(dx) * H >= abs(dy) * W:
        return x + (W / 2) * (1 if dx > 0 else -1), y + dy * (W / 2) / max(abs(dx), 1e-9) * 0.0
    return x, y + (H / 2) * (1 if dy > 0 else -1)


fig, ax = plt.subplots(figsize=(16.5, 9.3))
ax.set_xlim(0, 17.6)
ax.set_ylim(0, 9.3)
ax.axis("off")

ax.text(0.15, 9.05, "Şekil 1 — Omurga şeması: grup G231210035 · Şablon 1 (web sunucu logları)",
        fontsize=15, color=YAZI, weight="bold", va="top")
ax.text(0.15, 8.55, "Üst sıra: akış hattı (saniyeler) · alt sıra: toplu hat (14 günlük geçmiş) · "
        "numaralı oklar = Bölüm 3'teki garanti tablosunun satırları · kit tek bilgisayarda (tek düğüm, tek kopya)",
        fontsize=10, color=IKINCIL, va="top")

for ad, (x, y, renk, baslik, satirlar) in KUTULAR.items():
    ax.add_patch(FancyBboxPatch((x - W / 2, y - H / 2), W, H, boxstyle="round,pad=0.02,rounding_size=0.12",
                                facecolor=renk, edgecolor=CIZGI, linewidth=1.2))
    ax.text(x, y + H / 2 - 0.22, baslik, ha="center", va="center", fontsize=11.5, weight="bold", color=YAZI)
    for i, s in enumerate(satirlar):
        ax.text(x, y + 0.12 - i * 0.33, s, ha="center", va="center", fontsize=8.8, color=YAZI)

for a, b, no, etiket, kesik, egri in OKLAR:
    x1, y1 = kenar(a, b)
    x2, y2 = kenar(b, a)
    if a == "akis" and b == "kuyruk":            # geri dönen ok: kutuların üstünden
        x1, y1 = KUTULAR[a][0] - 0.6, KUTULAR[a][1] + H / 2
        x2, y2 = KUTULAR[b][0] + 0.6, KUTULAR[b][1] + H / 2
    ok = FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=16, linewidth=1.6,
                         color=CIZGI, linestyle="--" if kesik else "-", connectionstyle=f"arc3,rad={egri}")
    ax.add_patch(ok)
    mx, my = (x1 + x2) / 2, (y1 + y2) / 2
    if egri:
        mx, my = mx, my + 0.62
    ax.add_patch(Circle((mx, my), 0.2, facecolor="white", edgecolor=CIZGI, linewidth=1.2, zorder=5))
    ax.text(mx, my, str(no), ha="center", va="center", fontsize=10, weight="bold", color=YAZI, zorder=6)
    if etiket:
        dikey = abs(x2 - x1) < 0.01
        yatay = abs(y2 - y1) < 0.01 and not egri
        if dikey:
            tx, ty, ha = mx + 0.3, my, "left"
        elif yatay:                              # dar aralık: etiketi kutuların altına yaz
            tx, ty, ha = mx, y1 - H / 2 - 0.28, "center"
        elif egri:
            tx, ty, ha = mx + 0.3, my, "left"
        else:                                    # eğik ok: aşağı inen okta etiket dairenin altına
            tx, ty, ha = (mx, my + 0.33, "center") if y2 >= y1 else (mx - 0.3, my, "right")
        ax.text(tx, ty, etiket, fontsize=8.5, color=IKINCIL, ha=ha, va="center", zorder=6)

ax.text(0.15, 0.25, "Renk: mavi = akış hattı · turuncu = toplu hat · gri = ortak · kesikli ok = akış işinin Kafka'ya geri "
        "yazdığı konular (alarmlar, yavas_yollar)", fontsize=9, color=IKINCIL)
os.makedirs(os.path.dirname(CIKTI), exist_ok=True)
fig.savefig(CIKTI, dpi=150, bbox_inches="tight")
print(f"  🖼  {os.path.relpath(CIKTI, KOK)}")
