# -*- coding: utf-8 -*-
"""ARAMA — Şablon 1 · Z9 (Adım 12): temiz logları Elasticsearch'e yükler; arama ve toplama sorguları çalıştırır.

  docker compose --profile arama up -d                  # Kibana panosu da: --profile pano
  docker compose exec araclar python araclar/es_log.py                       # en son günün olayları
  docker compose exec araclar python araclar/es_log.py --gun 2026-10-20 --adet 300000

Kaynak: toplu_log.py'nin yazdığı s3://islenmis/log/ (Parquet) — DuckDB ile okunur (Spark'a ES bağlayıcısı gerekmez).
Ham IP Elasticsearch'e de girmez (KVKK): yalnızca ip_ag (son bölüm sıfır) ve ip_takma.

Kibana (http://localhost:5601): Stack Management → Data Views → "web-loglari", zaman alanı olay_zamani.
  Discover'da arayın; Dashboard'a iki görsel ekleyin (ör. saat başına 5xx sayısı, yol başına ortalama süre)
  ve ekran görüntüsünü kanit/ altına koyun.
"""
import argparse
import sys
import time

sys.path.insert(0, "/kit/araclar")
import duckdb
from elasticsearch import Elasticsearch, helpers

from olcum import olcum_yaz, yuzdelik
from ortak import ES_ADRES, S3_ANAHTAR, S3_GIZLI

IS = "es_log"
INDEKS = "web-loglari"

# TODO (Z9): eşleme ve analizör sizin kararınız — raporda gerekçelendirin.
#  • yol: keyword (tam eşleşme, toplama) + yol.hiyerarsi: path_hierarchy analizörü
#    "/api/stok/42" → ["/api", "/api/stok", "/api/stok/42"] → "/api altındaki bütün istekler" tek terim sorgusudur
#  • ajan: text (serbest arama) + ajan.ham: keyword (toplama)
#  • dynamic: strict → beklenmeyen alan gelirse indeksleme hata verir (eşleme kendiliğinden büyümez)
AYAR = {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0,      # tek düğüm: kopya yok (Z0'da yazın)
                 "analysis": {"tokenizer": {"yol_parcala": {"type": "path_hierarchy", "delimiter": "/"}},
                              "analyzer": {"yol_hiyerarsi": {"type": "custom", "tokenizer": "yol_parcala"}}}},
    "mappings": {"dynamic": "strict", "properties": {
        "olay_zamani": {"type": "date"}, "tarih": {"type": "keyword"}, "tr_saat": {"type": "byte"},
        "ip_ag": {"type": "ip"}, "ip_takma": {"type": "keyword"},
        "yontem": {"type": "keyword"},
        "yol": {"type": "keyword", "fields": {"hiyerarsi": {"type": "text", "analyzer": "yol_hiyerarsi"}}},
        "yol_kalip": {"type": "keyword"},
        "durum": {"type": "short"}, "bayt": {"type": "long"}, "sure_ms": {"type": "float"},
        "ajan": {"type": "text", "fields": {"ham": {"type": "keyword"}}},
        "bot": {"type": "boolean"}, "hata_5xx": {"type": "boolean"},
        "ulke": {"type": "keyword"}, "kurum_turu": {"type": "keyword"}}},
}
SUTUNLAR = ["olay_zamani", "tarih", "tr_saat", "ip_ag", "ip_takma", "yontem", "yol", "yol_kalip", "durum",
            "bayt", "sure_ms", "ajan", "bot", "hata_5xx", "ulke", "kurum_turu"]


def duckdb_baglan():
    c = duckdb.connect()
    c.execute(f"""LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
                  SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}';
                  SET s3_region='us-east-1'""")
    return c


def belgeler(c, gun, adet):
    sorgu = f"""SELECT {', '.join(s if s != 'tarih' else 'CAST(tarih AS VARCHAR) AS tarih' for s in SUTUNLAR)}
                FROM read_parquet('s3://islenmis/log/*/*.parquet', hive_partitioning = true)
                WHERE CAST(tarih AS VARCHAR) = '{gun}' LIMIT {adet}"""
    sonuc = c.execute(sorgu)
    while True:
        parti = sonuc.fetchmany(5000)
        if not parti:
            break
        for satir in parti:
            kaynak = dict(zip(SUTUNLAR, satir))
            kaynak["olay_zamani"] = kaynak["olay_zamani"].isoformat() + "Z"     # Parquet'te UTC
            yield {"_index": INDEKS, "_source": kaynak}


def zamanla(fonk, tekrar):
    sureler = []
    for _ in range(tekrar):
        t0 = time.perf_counter()
        fonk()
        sureler.append((time.perf_counter() - t0) * 1000)
    return sureler


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--gun", default=None, help="yüklenecek gün (yyyy-aa-gg); varsayılan: en son gün")
    ap.add_argument("--adet", type=int, default=200_000, help="en fazla kaç olay yüklensin")
    ap.add_argument("--tekrar", type=int, default=50, help="sorgu gecikmesi ölçümünde tekrar")
    a = ap.parse_args()

    c = duckdb_baglan()
    gun = a.gun or c.execute("SELECT max(CAST(tarih AS VARCHAR)) FROM read_parquet("
                             "'s3://islenmis/log/*/*.parquet', hive_partitioning = true)").fetchone()[0]
    es = Elasticsearch(ES_ADRES, request_timeout=120)
    if es.indices.exists(index=INDEKS):
        es.indices.delete(index=INDEKS)
    es.indices.create(index=INDEKS, **AYAR)
    es.indices.put_settings(index=INDEKS, settings={"refresh_interval": "-1"})   # toplu yüklemede yenileme kapalı

    print(f"→ {gun} günü yükleniyor (en fazla {a.adet:,} olay)…")
    t0 = time.perf_counter()
    basarili, _ = helpers.bulk(es, belgeler(c, gun, a.adet), chunk_size=5000, stats_only=True)
    sure = time.perf_counter() - t0
    es.indices.put_settings(index=INDEKS, settings={"refresh_interval": "1s"})
    es.indices.refresh(index=INDEKS)
    olcum_yaz(IS, "es_indekslenen_belge", basarili, "belge", f"gün {gun}")
    olcum_yaz(IS, "es_indeksleme_hizi", round(basarili / sure), "belge/s", f"{sure:.1f} s · refresh kapalıyken")
    boyut = es.indices.stats(index=INDEKS)["indices"][INDEKS]["total"]["store"]["size_in_bytes"]
    olcum_yaz(IS, "es_indeks_boyutu", round(boyut / 1024 / 1024, 1), "MB", f"{basarili:,} belge")

    # Analizör ne yapıyor?
    for analizor in ("yol_hiyerarsi", "standard"):
        b = es.indices.analyze(index=INDEKS, analyzer=analizor, text="/api/stok/42")["tokens"]
        print(f"  '/api/stok/42' → {analizor}: {[t['token'] for t in b]}")

    # ── Arama 1: /api altında 5xx veren en yavaş istekler (path_hierarchy sayesinde tek terim) ──
    q1 = {"bool": {"filter": [{"term": {"yol.hiyerarsi": "/api"}}, {"range": {"durum": {"gte": 500}}}]}}
    r = es.search(index=INDEKS, query=q1, sort=[{"sure_ms": "desc"}], size=5)
    print(f"\nArama 1 — /api altında 5xx: {r['hits']['total']['value']:,} sonuç; en yavaş beşi:")
    for h in r["hits"]["hits"]:
        s = h["_source"]
        print(f"  {s['olay_zamani']}  {s['yol']:<16} {s['durum']}  {s['sure_ms']:.0f} ms")
    sureler = zamanla(lambda: es.search(index=INDEKS, query=q1, sort=[{"sure_ms": "desc"}], size=5), a.tekrar)
    olcum_yaz(IS, "es_arama1_p50", round(yuzdelik(sureler, 50), 1), "ms", f"{a.tekrar} tekrar")
    olcum_yaz(IS, "es_arama1_p99", round(yuzdelik(sureler, 99), 1), "ms", f"{a.tekrar} tekrar")

    # ── Arama 2: serbest metin — ajanında "googlebot" geçen istekler ──
    r = es.search(index=INDEKS, query={"match": {"ajan": "googlebot"}}, size=0, track_total_hits=True)
    print(f"Arama 2 — ajanında 'googlebot': {r['hits']['total']['value']:,} istek")

    # ── Toplama 1: yol başına istek, 5xx, ortalama ve p95 süre ──
    aggs1 = {"yollar": {"terms": {"field": "yol_kalip", "size": 20},
                        "aggs": {"hata": {"filter": {"range": {"durum": {"gte": 500}}}},
                                 "ort": {"avg": {"field": "sure_ms"}},
                                 "p95": {"percentiles": {"field": "sure_ms", "percents": [95]}}}}}
    r = es.search(index=INDEKS, size=0, aggs=aggs1)
    print("\nToplama 1 — yol başına (5xx sayısına göre sıralı):")
    kovalar = sorted(r["aggregations"]["yollar"]["buckets"], key=lambda k: -k["hata"]["doc_count"])
    for k in kovalar:
        print(f"  {k['key']:<16} istek={k['doc_count']:>7,} 5xx={k['hata']['doc_count']:>6,} "
              f"ort={k['ort']['value']:.0f} ms p95={list(k['p95']['values'].values())[0]:.0f} ms")
    sureler = zamanla(lambda: es.search(index=INDEKS, size=0, aggs=aggs1), a.tekrar)
    olcum_yaz(IS, "es_toplama1_p50", round(yuzdelik(sureler, 50), 1), "ms", f"{a.tekrar} tekrar")
    olcum_yaz(IS, "es_toplama1_p99", round(yuzdelik(sureler, 99), 1), "ms", f"{a.tekrar} tekrar")

    # ── Toplama 2: saat başına 5xx sayısı (hata patlamaları nerede?) ──
    aggs2 = {"saat": {"date_histogram": {"field": "olay_zamani", "fixed_interval": "1h"},
                      "aggs": {"hata": {"filter": {"range": {"durum": {"gte": 500}}}}}}}
    r = es.search(index=INDEKS, size=0, aggs=aggs2)
    saatler = sorted(r["aggregations"]["saat"]["buckets"], key=lambda k: -k["hata"]["doc_count"])[:5]
    print("\nToplama 2 — en çok 5xx görülen beş saat (UTC):")
    for k in saatler:
        print(f"  {k['key_as_string']}  5xx={k['hata']['doc_count']:,} / {k['doc_count']:,} istek")


if __name__ == "__main__":
    main()
