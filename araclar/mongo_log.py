# -*- coding: utf-8 -*-
"""SERVİS DEPOSU — Şablon 1 · Z6 (Adım 9): toplu hattın saatlik yol özetlerini MongoDB'ye yazar ve
erişim desenlerinin gecikmesini ölçer (kararların ölçümle gerekçesi: rapor Bölüm 9.1).

  docker compose --profile servis up -d
  docker compose exec araclar python araclar/mongo_log.py --sinir-ms 50
  docker compose exec araclar python araclar/mongo_log.py --sinir-ms 50 --olcek-gun 1095   # + ölçek deneyi

Kaynak: toplu_log.py'nin yazdığı s3://islenmis/log_sonuc/servis_ozet/ (Parquet; yol × gün × saat) — DuckDB ile okunur.

Erişim desenleri (pano ve servis):
  E1  "Şu yolun şu günkü saatlik grafiği"            → pano her açılışta · tek belge okuması (_id)
  E2  "Şu günün en çok 5xx üreten beş yolu"            → pano ana sayfası · (tarih, toplam_hata_5xx) indeksi
  E3  "Şu yolun son 7 günlük gidişatı"                 → yol sayfası · (yol_kalip, tarih) indeksi, aralık sorgusu

Veri modeli (gömme): bir belge = bir yol kalıbının bir günü; o günün 24 saati belgenin İÇİNDE.
  _id = "<yol_kalip>|<tarih>" → E1 tek bir _id okumasıdır; yeniden yükleme aynı _id'nin üzerine yazar (idempotent).
  Karşılaştırma için referans modeli de kurulur (`yol_saatlik`: her saat ayrı belge) ve E1 iki modelde ölçülür.
Ölçülenler: p50/p99 (her desen --tekrar kez), indeksli ↔ indekssiz E2 (incelenen belge sayısı dahil),
  iki kez yükleme sonrası belge sayısı, ortalama belge boyutu; --olcek-gun ile aynı ölçümler 1095 günlük
  (14 günlük belgelerin tarihi kaydırılarak çoğaltılmış, SENTETİK) koleksiyonda.
Shard anahtarı tartışması (Z6, Adım 9.4): rapor Bölüm 9.1.
"""
import argparse
import random
import sys
import time
from collections import defaultdict
from datetime import date, timedelta

sys.path.insert(0, "/kit/araclar")
import duckdb
from pymongo import ASCENDING, DESCENDING, MongoClient, ReplaceOne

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


def olc(ad, fonk, tekrar, sinir, ek=""):
    for _ in range(min(20, tekrar)):        # ısınma: bağlantı havuzu ve önbellek (ölçüme girmez)
        fonk()
    sureler = []
    for _ in range(tekrar):
        t0 = time.perf_counter()
        fonk()
        sureler.append((time.perf_counter() - t0) * 1000)
    p50, p99 = yuzdelik(sureler, 50), yuzdelik(sureler, 99)
    karar = "" if sinir is None else (" · sınırın ALTINDA ✅" if p99 <= sinir else " · sınırı AŞIYOR ❌")
    olcum_yaz(IS, f"{ad}_p50", round(p50, 3), "ms", f"{tekrar} sorgu {ek}".strip())
    olcum_yaz(IS, f"{ad}_p99", round(p99, 3), "ms", f"{tekrar} sorgu · en büyük {max(sureler):.2f} ms{karar} {ek}".strip())
    return p99


def incelenen(imlec):
    """explain('executionStats') → (plan özeti, incelenen belge, dönen belge)."""
    p = imlec.explain()
    es = p.get("executionStats", {})
    plan = str(p.get("queryPlanner", {}).get("winningPlan", {}))
    tur = "IXSCAN" if "IXSCAN" in plan else ("COLLSCAN" if "COLLSCAN" in plan else plan[:40])
    return tur, es.get("totalDocsExamined"), es.get("nReturned")


def desenleri_olc(k, belgeler, a, etiket):
    """E1, E2 (indekssiz ↔ indeksli), E3'ü bir koleksiyonda ölçer."""
    kimlikler = [b["_id"] for b in belgeler]
    gunler = sorted({b["tarih"] for b in belgeler})
    yollar = sorted({b["yol_kalip"] for b in belgeler})
    rnd = random.Random(461)
    n = k.count_documents({})

    olc(f"{etiket}e1_tek_belge", lambda: k.find_one({"_id": rnd.choice(kimlikler)}), a.tekrar, a.sinir_ms,
        f"· {n} belge · gömme modeli, _id okuması")

    def e2_sorgu(gun):
        return k.find({"tarih": gun}, {"yol_kalip": 1, "toplam_hata_5xx": 1}).sort("toplam_hata_5xx", DESCENDING).limit(5)

    # E2 indekssiz: önce indeksi kaldır, ölç; sonra indeksi kur, yine ölç (önce / sonra)
    k.drop_indexes()
    tur, inc, don = incelenen(e2_sorgu(gunler[-1]))
    olcum_yaz(IS, f"{etiket}e2_indekssiz_incelenen_belge", inc, "belge", f"{tur} · {don} sonuç · {n} belge")
    olc(f"{etiket}e2_indekssiz", lambda: list(e2_sorgu(rnd.choice(gunler))), a.tekrar, a.sinir_ms, f"· {tur}")
    k.create_index([("tarih", ASCENDING), ("toplam_hata_5xx", DESCENDING)])
    k.create_index([("yol_kalip", ASCENDING), ("tarih", ASCENDING)])
    tur, inc, don = incelenen(e2_sorgu(gunler[-1]))
    olcum_yaz(IS, f"{etiket}e2_indeksli_incelenen_belge", inc, "belge", f"{tur} · {don} sonuç · {n} belge")
    olc(f"{etiket}e2_indeksli", lambda: list(e2_sorgu(rnd.choice(gunler))), a.tekrar, a.sinir_ms, f"· {tur}")

    def e3():
        bit = rnd.choice(gunler[6:])
        bas = (date.fromisoformat(bit) - timedelta(days=6)).isoformat()
        return list(k.find({"yol_kalip": rnd.choice(yollar), "tarih": {"$gte": bas, "$lte": bit}},
                           {"tarih": 1, "toplam_istek": 1, "toplam_hata_5xx": 1}).sort("tarih", ASCENDING))
    olc(f"{etiket}e3_yol_son7gun", e3, a.tekrar, a.sinir_ms, "· (yol_kalip, tarih) indeksi")
    print(f"  [{etiket or 'gercek'}] E2 örneği ({gunler[-1]}):",
          [(d["yol_kalip"], d["toplam_hata_5xx"]) for d in e2_sorgu(gunler[-1])])


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sinir-ms", type=float, default=None, help="senaryo kartındaki 'Servis sorgusu p99' sınırı")
    ap.add_argument("--tekrar", type=int, default=1000)
    ap.add_argument("--olcek-gun", type=int, default=0,
                    help="ek ölçek deneyi: belgeleri tarihi kaydırarak bu kadar güne çoğalt (SENTETİK; ör. 1095)")
    a = ap.parse_args()

    belgeler = belgeleri_kur(ozetleri_oku())
    db = MongoClient(MONGO_ADRES)["bsm461"]
    k = db["yol_gunluk"]

    # Yeniden çalıştırınca çoğalmasın: _id'ye göre "varsa değiştir, yoksa ekle" (idempotent yazma, H3).
    # Kanıt: aynı belgeleri iki kez yazıp belge sayısına bakıyoruz.
    for kez in (1, 2):
        t0 = time.perf_counter()
        k.bulk_write([ReplaceOne({"_id": b["_id"]}, b, upsert=True) for b in belgeler], ordered=False)
        olcum_yaz(IS, f"mongo_yukleme_{kez}_sonra_belge", k.count_documents({}), "belge",
                  f"{len(belgeler)} belge yazıldı · {time.perf_counter() - t0:.2f} s · upsert (_id = yol|tarih)")
    st = db.command("collstats", "yol_gunluk")
    olcum_yaz(IS, "mongo_ortalama_belge_boyutu", st.get("avgObjSize"), "bayt",
              f"gömme: 1 belge = 1 yol × 1 gün × 24 saat · koleksiyon {st.get('size')} bayt")

    # Referans modeli (karşılaştırma): her saat ayrı belge; E1 = 24 belge okuması
    r = db["yol_saatlik"]
    r.drop()
    r.insert_many([{"yol_kalip": b["yol_kalip"], "tarih": b["tarih"], **s} for b in belgeler for s in b["saatler"]])
    r.create_index([("yol_kalip", ASCENDING), ("tarih", ASCENDING), ("saat", ASCENDING)])
    rnd = random.Random(461)
    ciftler = [(b["yol_kalip"], b["tarih"]) for b in belgeler]

    def e1_ref():
        y, t = rnd.choice(ciftler)
        return list(r.find({"yol_kalip": y, "tarih": t}).sort("saat", ASCENDING))
    olc("e1_referans_24_belge", e1_ref, a.tekrar, a.sinir_ms,
        f"· referans modeli: {r.count_documents({})} saatlik belge, (yol_kalip, tarih, saat) indeksi")

    desenleri_olc(k, belgeler, a, "")

    if a.olcek_gun:
        # SENTETİK ölçek deneyi: 14 günlük gerçek belgeler, tarihleri geriye kaydırılarak --olcek-gun güne çoğaltılır.
        # Amaç yalnızca belge SAYISININ indeks ↔ tam tarama farkına etkisini görmek; değerler gerçek değildir.
        gunler = sorted({b["tarih"] for b in belgeler})
        son = date.fromisoformat(gunler[-1])
        gune_gore = defaultdict(list)
        for b in belgeler:
            gune_gore[b["tarih"]].append(b)
        olcek = []
        for i in range(a.olcek_gun):
            yeni_gun = (son - timedelta(days=i)).isoformat()
            for b in gune_gore[gunler[-1 - (i % len(gunler))]]:
                olcek.append({**b, "_id": f"{b['yol_kalip']}|{yeni_gun}", "tarih": yeni_gun})
        ko = db["yol_gunluk_olcek"]
        ko.drop()
        ko.insert_many(olcek)
        olcum_yaz(IS, "olcek_belge", ko.count_documents({}), "belge",
                  f"SENTETİK: {a.olcek_gun} gün × {len(gune_gore[gunler[-1]])} yol (14 günlük belgeler çoğaltıldı)")
        desenleri_olc(ko, olcek, a, "olcek_")


if __name__ == "__main__":
    main()
