# -*- coding: utf-8 -*-
"""SERVİS DEPOSU — Şablon 1 · Z6 (Adım 9): toplu hattın saatlik yol özetlerini MongoDB'ye yazar
ve iki erişim deseninin gecikmesini ölçer.

  docker compose --profile servis up -d
  docker compose exec araclar python araclar/mongo_log.py --sinir-ms <kartınızdaki p99 sınırı>

Kaynak: toplu_log.py'nin yazdığı s3://islenmis/log_sonuc/servis_ozet/ (Parquet) — DuckDB ile okunur.

Erişim desenleri (TODO Z6: kendi panonuza/kullanıcınıza göre düzeltin, raporda tabloya yazın):
  E1  "Şu yolun şu günkü saatlik grafiği"          → pano her açılışta · tek belge okuması
  E2  "Şu günün en çok 5xx üreten beş yolu"          → pano ana sayfası · tarih indeksi + sıralama

Veri modeli (gömme): bir belge = bir yol kalıbının bir günü; o günün 24 saati belgenin İÇİNDE.
  _id = "<yol_kalip>|<tarih>" → E1 tek bir _id okumasıdır, birleştirme (join) gerekmez.
  Referans modeli (her saat ayrı belge) E1'i 24 belge okumasına çevirirdi.
Shard anahtarı (TODO Z6): {tarih: 1} monoton artar → bütün yeni yazmalar son parçaya (sıcak shard) gider;
  {_id: "hashed"} yazmaları dağıtır ama E2 gibi tarih aralığı sorguları bütün shard'lara gider.
"""
import argparse
import random
import sys
import time
from collections import defaultdict

sys.path.insert(0, "/kit/araclar")
import duckdb
from pymongo import DESCENDING, MongoClient, ReplaceOne

from olcum import olcum_yaz, yuzdelik
from ortak import MONGO_ADRES, S3_ANAHTAR, S3_GIZLI

IS = "mongo_log"


def ozetleri_oku():
    c = duckdb.connect()
    c.execute(f"""LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
                  SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}';
                  SET s3_region='us-east-1'""")
    return c.execute("""SELECT yol_kalip, tarih, tr_saat, istek, hata_5xx, ort_ms, p95_ms
                        FROM read_parquet('s3://islenmis/log_sonuc/servis_ozet/*.parquet')""").fetchall()


def belgeleri_kur(satirlar):
    gruplar = defaultdict(list)
    for yol, tarih, saat, istek, hata, ort, p95 in satirlar:
        gruplar[(yol, tarih)].append({"saat": int(saat), "istek": int(istek), "hata_5xx": int(hata),
                                      "ort_ms": float(ort or 0), "p95_ms": float(p95 or 0)})
    belgeler = []
    for (yol, tarih), saatler in gruplar.items():
        saatler.sort(key=lambda s: s["saat"])
        belgeler.append({"_id": f"{yol}|{tarih}", "yol_kalip": yol, "tarih": tarih,
                         "toplam_istek": sum(s["istek"] for s in saatler),
                         "toplam_hata_5xx": sum(s["hata_5xx"] for s in saatler),
                         "saatler": saatler})
    return belgeler


def olc(ad, fonk, tekrar, sinir):
    sureler = []
    for _ in range(tekrar):
        t0 = time.perf_counter()
        fonk()
        sureler.append((time.perf_counter() - t0) * 1000)
    p50, p99 = yuzdelik(sureler, 50), yuzdelik(sureler, 99)
    karar = "" if sinir is None else (" · sınırın ALTINDA ✅" if p99 <= sinir else " · sınırı AŞIYOR ❌")
    olcum_yaz(IS, f"{ad}_p50", round(p50, 2), "ms", f"{tekrar} sorgu")
    olcum_yaz(IS, f"{ad}_p99", round(p99, 2), "ms", f"{tekrar} sorgu{karar}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sinir-ms", type=float, default=None, help="senaryo kartındaki 'Servis sorgusu p99' sınırı")
    ap.add_argument("--tekrar", type=int, default=1000)
    a = ap.parse_args()

    belgeler = belgeleri_kur(ozetleri_oku())
    db = MongoClient(MONGO_ADRES)["bsm461"]
    koleksiyon = db["yol_gunluk"]

    # Yeniden çalıştırınca çoğalmasın: _id'ye göre "varsa değiştir, yoksa ekle" (idempotent yazma, H3)
    t0 = time.perf_counter()
    koleksiyon.bulk_write([ReplaceOne({"_id": b["_id"]}, b, upsert=True) for b in belgeler], ordered=False)
    olcum_yaz(IS, "mongo_yazilan_belge", len(belgeler), "belge", f"{time.perf_counter() - t0:.2f} s")
    koleksiyon.create_index([("tarih", 1), ("toplam_hata_5xx", DESCENDING)])     # E2 için

    kimlikler = [b["_id"] for b in belgeler]
    gunler = sorted({b["tarih"] for b in belgeler})
    rnd = random.Random(461)

    ornek = koleksiyon.find_one({"_id": kimlikler[0]})
    print(f"E1 örneği: {ornek['_id']} · {len(ornek['saatler'])} saat · {ornek['toplam_istek']:,} istek")
    olc("e1_tek_belge", lambda: koleksiyon.find_one({"_id": rnd.choice(kimlikler)}), a.tekrar, a.sinir_ms)

    def e2():
        return list(koleksiyon.find({"tarih": rnd.choice(gunler)}, {"yol_kalip": 1, "toplam_hata_5xx": 1})
                    .sort("toplam_hata_5xx", DESCENDING).limit(5))
    print("E2 örneği:", [(d["yol_kalip"], d["toplam_hata_5xx"]) for d in e2()])
    olc("e2_gunun_en_cok_hatasi", e2, a.tekrar, a.sinir_ms)

    plan = koleksiyon.find({"tarih": gunler[0]}).sort("toplam_hata_5xx", DESCENDING).limit(5).explain()
    asama = plan.get("queryPlanner", {}).get("winningPlan", {})
    print("E2 sorgu planı (IXSCAN görmelisiniz):", str(asama)[:300])


if __name__ == "__main__":
    main()
