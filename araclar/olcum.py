# -*- coding: utf-8 -*-
"""araclar kapsayıcısındaki betikler için ölçüm kaydı — is/ortak_log.py'deki olcum_yaz ile aynı dosyaya yazar."""
import csv
import os
from datetime import datetime

KANIT = os.environ.get("KANIT", "/kit/kanit")


def olcum_yaz(is_adi, olcum, deger, birim, aciklama=""):
    os.makedirs(KANIT, exist_ok=True)
    yol = os.path.join(KANIT, "olcumler.csv")
    yeni = not os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["zaman", "is", "olcum", "deger", "birim", "aciklama"])
        w.writerow([datetime.now().strftime("%Y-%m-%d %H:%M:%S"), is_adi, olcum, deger, birim, aciklama])
    print(f"  📏 {olcum}: {deger} {birim}  {aciklama}")


def yuzdelik(degerler, p):
    """Yüzdelik (p: 0–100), en yakın sıra (nearest-rank) yöntemiyle."""
    import math
    s = sorted(degerler)
    if not s:
        return 0.0
    k = max(0, min(len(s) - 1, math.ceil(p / 100 * len(s)) - 1))
    return s[k]
