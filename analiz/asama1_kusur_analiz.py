"""Aşama 1 — kanit/kusur-ornekleri.txt dosyasındaki dört veri kusurunu ölçer.

Çalıştırma (depo kökünden):
    docker compose exec -T araclar python analiz/asama1_kusur_analiz.py
"""
import csv
import json
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

GIRIS = Path("/kit/kanit/kusur-ornekleri.txt")
OLCUMLER = Path("/kit/kanit/olcumler.csv")
BEKLENEN_ALANLAR = ("olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan")


def parse_ts(s: str):
    if not s or not isinstance(s, str):
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None


def main() -> None:
    if not GIRIS.exists():
        print(f"Hata: {GIRIS} bulunamadı.", file=sys.stderr)
        sys.exit(1)

    satirlar = [
        s.rstrip("\r\n")
        for s in GIRIS.read_text(encoding="utf-8-sig").splitlines()
        if "\t" in s
    ]
    toplam = len(satirlar)
    print(f"Toplam okunan ileti: {toplam}")

    ip_sayac = Counter()
    json_sayac = Counter()
    tekrar_ornek = None

    kirli_kayitlar = []
    gec_olaylar = []

    for idx, satir in enumerate(satirlar, start=1):
        parcalar = satir.split("\t", 2)
        if len(parcalar) == 3 and parcalar[0].startswith("CreateTime:"):
            create_ms = int(parcalar[0].split(":", 1)[1])
            create_ts = datetime.fromtimestamp(create_ms / 1000.0, tz=timezone.utc)
            anahtar, ham_json = parcalar[1], parcalar[2]
        else:
            create_ts = None
            anahtar, ham_json = satir.split("\t", 1)

        json_sayac[ham_json] += 1
        if json_sayac[ham_json] == 2 and tekrar_ornek is None:
            tekrar_ornek = (idx, anahtar, ham_json)

        try:
            veri = json.loads(ham_json)
        except json.JSONDecodeError:
            kirli_kayitlar.append((idx, "bozuk_json", ham_json))
            continue

        ip = veri.get("ip") or anahtar
        if ip:
            ip_sayac[ip] += 1

        eksikler = [a for a in BEKLENEN_ALANLAR if a not in veri]
        boslar = [a for a in BEKLENEN_ALANLAR if a in veri and (veri[a] is None or veri[a] == "")]
        if eksikler or boslar:
            kirli_kayitlar.append((idx, f"eksik={eksikler}, bos={boslar}", ham_json))

        ts = parse_ts(veri.get("olay_zamani"))
        if ts is not None and create_ts is not None:
            gecikme_sn = (create_ts - ts).total_seconds()
            if gecikme_sn >= 5.0:
                gec_olaylar.append((idx, gecikme_sn, create_ts.isoformat(), ham_json))

    # 1. Çarpık anahtar
    ilk5 = ip_sayac.most_common(5)
    ilk5_toplam = sum(c for _, c in ilk5)
    ilk5_payi = round(100.0 * ilk5_toplam / toplam, 2) if toplam else 0.0
    ilk1_ip, ilk1_adet = ilk5[0] if ilk5 else ("-", 0)
    ilk1_payi = round(100.0 * ilk1_adet / toplam, 2) if toplam else 0.0

    # 2. Geç olay
    gec_adet = len(gec_olaylar)
    gec_orani = round(100.0 * gec_adet / toplam, 2) if toplam else 0.0
    en_gec = max(gec_olaylar, key=lambda x: x[1]) if gec_olaylar else None

    # 3. Tekrar eden olay
    tekrar_fazla = sum(c - 1 for c in json_sayac.values() if c > 1)
    tekrar_orani = round(100.0 * tekrar_fazla / toplam, 2) if toplam else 0.0

    # 4. Kirli kayıt
    kirli_adet = len(kirli_kayitlar)
    kirli_orani = round(100.0 * kirli_adet / toplam, 2) if toplam else 0.0

    print("\n=== 1. ÇARPIK ANAHTAR (IP) ===")
    print(f"Farklı IP sayısı: {len(ip_sayac)}")
    print(f"İlk 1 IP: {ilk1_ip} -> {ilk1_adet} ileti (%{ilk1_payi})")
    print(f"İlk 5 IP: {ilk5} -> {ilk5_toplam}/{toplam} ileti (%{ilk5_payi})")

    print("\n=== 2. GEÇ OLAY (>= 5 sn geride) ===")
    print(f"Geç olay sayısı: {gec_adet}/{toplam} (%{gec_orani})")
    if en_gec:
        print(f"En geç örnek (satır {en_gec[0]}, gecikme {en_gec[1]:.1f} s, gördüğümüz max {en_gec[2]}):")
        print(f"  {en_gec[3]}")

    print("\n=== 3. TEKRAR EDEN OLAY ===")
    print(f"Fazladan tekrar sayısı: {tekrar_fazla}/{toplam} (%{tekrar_orani})")
    if tekrar_ornek:
        print(f"Örnek (satır {tekrar_ornek[0]}, anahtar={tekrar_ornek[1]}):")
        print(f"  {tekrar_ornek[2]}")

    print("\n=== 4. KİRLİ KAYIT ===")
    print(f"Kirli kayıt sayısı: {kirli_adet}/{toplam} (%{kirli_orani})")
    for idx, neden, ham in kirli_kayitlar[:3]:
        print(f"  Satır {idx} ({neden}): {ham}")

    # kanit/olcumler.csv dosyasına yaz (mevcut asama1 satırları yoksa ekle)
    OLCUMLER.parent.mkdir(parents=True, exist_ok=True)
    yeni_dosya = not OLCUMLER.exists() or OLCUMLER.stat().st_size == 0
    zaman = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    satir_listesi = [
        (zaman, "asama1", "ilk1_ip_payi", ilk1_payi, "%", f"{toplam} ileti, IP={ilk1_ip} ({ilk1_adet} adet)"),
        (zaman, "asama1", "ilk5_ip_payi", ilk5_payi, "%", f"{toplam} ileti ({ilk5_toplam} adet)"),
        (zaman, "asama1", "gec_olay_orani", gec_orani, "%", f"{gec_adet}/{toplam} ileti (>=5s gecikme)"),
        (zaman, "asama1", "en_buyuk_gecikme_sn", round(en_gec[1], 1) if en_gec else 0.0, "s", f"{toplam} ileti"),
        (zaman, "asama1", "tekrar_olay_orani", tekrar_orani, "%", f"{tekrar_fazla}/{toplam} fazladan tekrar"),
        (zaman, "asama1", "kirli_kayit_orani", kirli_orani, "%", f"{kirli_adet}/{toplam} eksik/boş alanlı kayıt"),
    ]
    with OLCUMLER.open("a", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        if yeni_dosya:
            w.writerow(["zaman", "is", "olcum", "deger", "birim", "aciklama"])
        w.writerows(satir_listesi)
    print(f"\nÖlçümler {OLCUMLER} dosyasına eklendi.")


if __name__ == "__main__":
    main()
