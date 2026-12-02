# -*- coding: utf-8 -*-
"""TABLO BİÇİMİ DENEYLERİ — Şablon 1 · Z7 (Adım 10). Önce toplu_log.py çalışmış olmalı.

  spark-submit is/delta_deney.py ikinci-yazma    # Delta'ya ikinci yazma: kritik olmayan boş alanları düzelt (UPDATE)
  spark-submit is/delta_deney.py gecmis          # DESCRIBE HISTORY + versionAsOf ile eski sürümü okuma

Atomik yazma deneyi (milyonlarca satırla yapın; yazma uzun sürsün diye çok sayıda dosya yazılır):
  spark-submit is/delta_deney.py hazirla         # deney için tam birer kopya: Delta + çıplak Parquet
  spark-submit is/delta_deney.py kes-delta       # "YAZMA BAŞLADI" görünce Ctrl+C
  spark-submit is/delta_deney.py kes-parquet     # "YAZMA BAŞLADI" görünce Ctrl+C
  spark-submit is/delta_deney.py kontrol         # iki kopya da hâlâ okunuyor mu, satır sayısı ne?
(Her komutun başına: docker compose exec spark)
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession, functions as F

from ortak_log import PARQUET, TABLO, dosya_ozeti, olcum_yaz, oturum_ayarla

IS = "delta_deney"
KESME_DELTA = "s3a://tablolar/log_kesme"
KESME_PARQUET = "s3a://islenmis/log_kesme_parquet/"

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("komut", choices=["ikinci-yazma", "gecmis", "hazirla", "kes-delta", "kes-parquet", "kontrol"])
ap.add_argument("--dosya", type=int, default=400, help="kesme deneyinde yazılacak dosya sayısı (yazma uzasın)")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"delta-deney-{a.komut}").getOrCreate()
oturum_ayarla(spark)


def satir(yol, bicim):
    try:
        return spark.read.format(bicim).load(yol).count()
    except Exception as hata:                          # okunamıyorsa bunu da kanıt olarak yazacağız
        return f"OKUNAMADI: {type(hata).__name__}: {str(hata).splitlines()[0][:150]}"


if a.komut == "ikinci-yazma":
    # TODO (Z7): ikinci yazmanız başka bir şey olabilir (yeni gün eklemek, hatalı kaydı silmek…).
    once = spark.read.format("delta").load(TABLO).filter("ajan IS NULL").count()
    spark.sql(f"UPDATE delta.`{TABLO}` SET ajan = 'bilinmiyor', bot = false WHERE ajan IS NULL")
    sonra = spark.read.format("delta").load(TABLO).filter("ajan IS NULL").count()
    olcum_yaz(IS, "ikinci_yazma_duzeltilen", once - sonra, "satır", "UPDATE: ajan boş → 'bilinmiyor'")

elif a.komut == "gecmis":
    gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`")
    gecmis.select("version", "timestamp", "operation", "operationMetrics").show(truncate=60)
    son = gecmis.agg(F.max("version")).first()[0]
    for surum in sorted({0, max(son - 1, 0), son}):
        df = spark.read.format("delta").option("versionAsOf", surum).load(TABLO)
        n, bos = df.count(), df.filter("ajan IS NULL").count()
        print(f"  sürüm {surum}: {n:,} satır · ajanı boş: {bos:,}")
        olcum_yaz(IS, f"surum_{surum}_satir", n, "satır", f"ajanı boş: {bos}")

elif a.komut == "hazirla":
    kaynak = spark.read.parquet(PARQUET)
    kaynak.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(KESME_DELTA)
    kaynak.write.mode("overwrite").parquet(KESME_PARQUET)
    n = spark.read.format("delta").load(KESME_DELTA).count()
    olcum_yaz(IS, "kesme_beklenen_satir", n, "satır", "iki kopyanın da kesmeden önceki satır sayısı")

elif a.komut in ("kes-delta", "kes-parquet"):
    # Aynı veriyi çok sayıda dosyaya bölerek üzerine yazar → yazma uzar, Ctrl+C'ye vakit kalır
    yeni = spark.read.parquet(PARQUET).repartition(a.dosya)
    print(f"\n🔴 YAZMA BAŞLADI ({a.dosya} dosya) — şimdi Ctrl+C'ye basın\n", flush=True)
    if a.komut == "kes-delta":
        yeni.write.format("delta").mode("overwrite").save(KESME_DELTA)
    else:
        yeni.write.mode("overwrite").parquet(KESME_PARQUET)
    print("Yazma Ctrl+C'den önce bitti — --dosya değerini büyütüp yeniden deneyin.")

elif a.komut == "kontrol":
    d_n = satir(KESME_DELTA, "delta")
    d_surum = spark.sql(f"DESCRIBE HISTORY delta.`{KESME_DELTA}`").agg(F.max("version")).first()[0]
    p_n = satir(KESME_PARQUET, "parquet")
    p_bayt, p_dosya = dosya_ozeti(spark, KESME_PARQUET, ".parquet")
    print(f"  Delta  : {d_n} satır · son sürüm {d_surum}")
    print(f"  Parquet: {p_n} satır · {p_dosya} parquet dosyası")
    olcum_yaz(IS, "kesme_sonrasi_delta_satir", d_n, "satır", f"son sürüm {d_surum}")
    olcum_yaz(IS, "kesme_sonrasi_parquet_satir", p_n, "satır", f"{p_dosya} dosya")

spark.stop()
