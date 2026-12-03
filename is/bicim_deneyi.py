# -*- coding: utf-8 -*-
"""DOSYA BİÇİMİ DENEYİ — Şablon 1 · Z2 (Adım 6.3): JSON ↔ Parquet ve üç sıkıştırma kodeki.

  docker compose exec spark spark-submit is/bicim_deneyi.py            # her sorgu 3 kez
  docker compose exec spark spark-submit is/bicim_deneyi.py --tekrar 5

Adil karşılaştırma için Parquet kopyaları HAM verinin aynı 8 sütunundan yazılır (zenginleştirme yok).
Ölçülenler (kanit/olcumler.csv):
  • şema çıkarımı ↔ elle şema: JSON'u okuyup saymanın süresi
  • JSON ve snappy / zstd / gzip Parquet: toplam boyut, dosya sayısı, yazma süresi
  • iki sorgunun her biçimdeki süresi:
      S1 "5xx veren istekleri yola göre say"   (filtre + gruplama → predicate pushdown)
      S2 "ortalama yanıt süresi"               (tek sütun → projection pushdown; JSON her satırı baştan sona ayrıştırır)
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession, functions as F

from ortak_log import HAM, SEMA, calistir, dosya_ozeti, mb, olcum_yaz, oturum_ayarla, sure_olc

IS = "bicim_deneyi"
HEDEF = os.environ.get("LOG_BICIM", "s3a://islenmis/log_bicim/")
KODEKLER = ["snappy", "zstd", "gzip"]

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--tekrar", type=int, default=3)
ap.add_argument("--sira", default=",".join(KODEKLER),
                help="kodeklerin deneme sırası (ör. gzip,zstd,snappy) — ilk denenen kodek JVM ısınmasını öder; "
                     "sırayı ters çevirip tekrar ölçmek bu etkiyi ayırır")
a = ap.parse_args()
KODEKLER = [k.strip() for k in a.sira.split(",") if k.strip() in KODEKLER]

spark = SparkSession.builder.appName("bicim-deneyi").getOrCreate()
oturum_ayarla(spark)


def s1(df):
    return df.filter(F.col("durum") >= 500).groupBy("yol").count()


def s2(df):
    return df.agg(F.avg("sure_ms"))


# ── Şema çıkarımı ↔ elle şema ──────────────────────────────────────────────
t0 = time.perf_counter()
spark.read.json(HAM).count()
olcum_yaz(IS, "json_okuma_sema_cikarimi", round(time.perf_counter() - t0, 2), "s", "spark.read.json — şema çıkarımı")
t0 = time.perf_counter()
spark.read.schema(SEMA).json(HAM).count()
olcum_yaz(IS, "json_okuma_elle_sema", round(time.perf_counter() - t0, 2), "s", "spark.read.schema(SEMA).json")

# ── JSON: boyut ve sorgu süreleri ──────────────────────────────────────────
json_df = spark.read.schema(SEMA).json(HAM)
j_bayt, j_dosya = dosya_ozeti(spark, HAM)
olcum_yaz(IS, "boyut_json", mb(j_bayt), "MB", f"{j_dosya} dosya")
for ad, sorgu in (("s1", s1), ("s2", s2)):
    ort, tum = sure_olc(lambda: calistir(sorgu(json_df)), a.tekrar)
    olcum_yaz(IS, f"{ad}_suresi_json", round(ort, 2), "s", f"süreler={[round(x, 2) for x in tum]}")

# ── Parquet: üç kodek ──────────────────────────────────────────────────────
for kodek in KODEKLER:
    yol = f"{HEDEF}{kodek}/"
    t0 = time.perf_counter()
    json_df.repartition("tarih").write.mode("overwrite").option("compression", kodek) \
        .partitionBy("tarih").parquet(yol)
    olcum_yaz(IS, f"yazma_suresi_{kodek}", round(time.perf_counter() - t0, 2), "s", f"sıra={a.sira}")
    p_bayt, p_dosya = dosya_ozeti(spark, yol, ".parquet")
    olcum_yaz(IS, f"boyut_parquet_{kodek}", mb(p_bayt), "MB",
              f"{p_dosya} dosya · JSON'un %{100 * p_bayt / max(j_bayt, 1):.1f}'i")
    pq = spark.read.parquet(yol)
    for ad, sorgu in (("s1", s1), ("s2", s2)):
        ort, tum = sure_olc(lambda: calistir(sorgu(pq)), a.tekrar)
        olcum_yaz(IS, f"{ad}_suresi_parquet_{kodek}", round(ort, 2), "s",
                  f"sıra={a.sira} · süreler={[round(x, 2) for x in tum]}")

print("\n✓ Bitti — sonuçlar kanit/olcumler.csv'de. Pushdown kanıtı: kanit/explain-2-hata-yollari.txt "
      "(PushedFilters, ReadSchema)")
spark.stop()
