# -*- coding: utf-8 -*-
"""AKIŞ ÇIKTISI KONTROLÜ — yeniden başlatma deneyinin (Adım 11.5) ve teslim garantisinin (Z8) kanıtı.

  docker compose exec spark spark-submit is/akis_kontrol.py --deney yb
  docker compose exec spark spark-submit is/akis_kontrol.py --deney yb --gonderilen 15000

akis_log.py --cikti delta'nın yazdığı Delta tablolarını okur ve şunları sayar:
  • A1 (5xx oranı): aynı pencere iki kez yazılmış mı? Toplam kaç olay sayıldı?
    (1 dk adımlı 5 dk pencerelerden yalnızca başlangıç dakikası 5'in katı olanlar zamanı örtüşmeden
     böler → her olay bunlardan TAM BİRİNDE sayılır; toplamları sayılan olay sayısını verir)
  • A2 (yavaş yol): aynı (pencere, yol) iki kez yazılmış mı? Kaç commit (sürüm) var?
--gonderilen: üreticinin en sonda yazdığı "toplam N olay" (tekrarlar hariç). Fark = kayıp + kirli + geç atılan.
Not: watermark yalnızca YENİ olay gelince ilerler. Üretici durunca son pencereler kesinleşmez (A2'de görünmez);
     son pencereleri kapatmak için üreticiyi birkaç saniye daha çalıştırın.
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession, functions as F

from ortak_log import olcum_yaz, oturum_ayarla

IS = "akis_kontrol"

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--deney", default="ana")
ap.add_argument("--gonderilen", type=int, default=None, help="üreticinin yazdığı toplam olay sayısı")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"akis-kontrol-{a.deney}").getOrCreate()
oturum_ayarla(spark)
kok = f"s3a://tablolar/akis_log_{a.deney}"

a1 = spark.read.format("delta").load(f"{kok}/a1_5xx")
a1_cift = a1.groupBy("baslangic").count().filter("count > 1").count()
a1_sayilan = (a1.filter(F.minute("baslangic") % 5 == 0).agg(F.sum("istek")).first()[0]) or 0
print(f"A1: {a1.count():,} pencere · iki kez yazılan pencere: {a1_cift} · sayılan olay: {a1_sayilan:,}")
a1.orderBy(F.desc("oran")).show(5, truncate=False)

a2 = spark.read.format("delta").load(f"{kok}/a2_yavas_yol")
a2_cift = a2.groupBy("baslangic", "yol_kalip").count().filter("count > 1").count()
a2_surum = spark.sql(f"DESCRIBE HISTORY delta.`{kok}/a2_yavas_yol`").count()
print(f"A2: {a2.count():,} satır · iki kez yazılan (pencere, yol): {a2_cift} · {a2_surum} commit")
a2.groupBy("yol_kalip").agg(F.round(F.avg("ort_ms"), 1).alias("ort_ms"),
                            F.round(F.max("p95_ms"), 1).alias("en_buyuk_p95_ms")) \
  .orderBy(F.desc("ort_ms")).show(15, truncate=False)

olcum_yaz(IS, "a1_iki_kez_yazilan_pencere", a1_cift, "pencere", f"deney={a.deney}")
olcum_yaz(IS, "a1_sayilan_olay", a1_sayilan, "olay", f"deney={a.deney}")
olcum_yaz(IS, "a2_iki_kez_yazilan_pencere", a2_cift, "satır", f"deney={a.deney}")
olcum_yaz(IS, "a2_commit_sayisi", a2_surum, "sürüm", f"deney={a.deney}")
if "yazilma" in a2.columns:
    # Kesin A2 cevabının gecikmesi: dakika penceresi bittikten kaç saniye sonra Delta'ya yazıldı?
    g = (a2.select("baslangic", (F.col("yazilma").cast("double") - F.col("bitis").cast("double")).alias("g"))
         .groupBy("baslangic").agg(F.min("g").alias("g")))
    r = g.agg(F.count("*").alias("n"), F.avg("g").alias("ort"), F.min("g").alias("min"), F.max("g").alias("max"),
              F.percentile_approx("g", 0.5).alias("medyan")).first()
    if r["n"]:
        print(f"A2 kesin cevap gecikmesi (pencere bitişinden yazılmaya): {r['n']} pencere · ortalama {r['ort']:.1f} s "
              f"· en küçük {r['min']:.1f} s · en büyük {r['max']:.1f} s")
        olcum_yaz(IS, "a2_kesin_cevap_gecikmesi", round(r["ort"], 1), "s",
                  f"deney={a.deney} · {r['n']} pencere · pencere bitişinden Delta'ya yazılmaya · medyan "
                  f"{r['medyan']:.1f} · en küçük {r['min']:.1f} · en büyük {r['max']:.1f} (watermark + kayıt tetiği)")
if a.gonderilen is not None:
    fark = a.gonderilen - a1_sayilan
    olcum_yaz(IS, "gonderilen_eksi_sayilan", fark, "olay",
              f"deney={a.deney} · gönderilen {a.gonderilen:,} · %{100 * fark / max(a.gonderilen, 1):.2f} "
              f"(eksi = fazla sayım, artı = kayıp/kirli/geç)")
spark.stop()
