# -*- coding: utf-8 -*-
"""KAFKA BÖLÜM SAYISI DENEYİ — Şablon 1 · Z8 (Adım 11.1): anahtar = ip iken kaç bölüm dengeli kalır?

  docker compose exec spark spark-submit is/kafka_bolum_deneyi.py

Üretici (confluent_kafka / librdkafka) iletiyi `ip` anahtarıyla gönderir. librdkafka'nın varsayılan bölümleyicisi
("consistent_random") anahtarlı iletide bölüm = CRC32(anahtar) mod bölüm_sayısı seçer. Bu iş, 14 günlük ham
verideki IP sıklıklarını sayar ve 1–12 bölüm için her bölüme düşecek ileti payını HESAPLAR:
  • en dolu bölümün payı (%)       • en dolu ÷ ortalama (1.0 = mükemmel denge)
  • alt sınır: en sıcak IP tek başına bir bölüme düştüğü için hiçbir bölüm sayısında en dolu bölümün payı
    o IP'nin payının altına inemez.
KVKK: ham IP yalnızca bellekte sayılır; çıktıya ve kanit/olcumler.csv'ye hiçbir IP yazılmaz.
Gerçek dağılımın kanıtı: konuyu seçilen bölüm sayısıyla açıp üreticiyi çalıştırdıktan sonra
  docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic web-loglari
"""
import os
import sys
import zlib

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession, functions as F

from ortak_log import HAM, SEMA, olcum_yaz, oturum_ayarla

IS = "kafka_bolum_deneyi"
ADAYLAR = [1, 2, 3, 4, 5, 6, 8, 12]

spark = SparkSession.builder.appName("kafka-bolum-deneyi").getOrCreate()
oturum_ayarla(spark)

sayim = (spark.read.schema(SEMA).json(HAM).filter(F.col("ip").isNotNull())
         .groupBy("ip").count().collect())
toplam = sum(r["count"] for r in sayim)
en_sicak = max(r["count"] for r in sayim) / toplam
print(f"{len(sayim)} farklı IP · {toplam:,} ileti · en sıcak IP'nin payı %{100 * en_sicak:.2f}")
olcum_yaz(IS, "en_sicak_ip_payi", round(100 * en_sicak, 2), "%",
          f"{len(sayim)} IP · {toplam} ileti (ham, 14 gün) · hiçbir bölüm sayısında en dolu bölüm bunun altına inemez")

print(f"\n  {'bölüm':>5} {'en dolu bölüm payı':>19} {'en dolu ÷ ortalama':>19} {'ideal pay':>10}")
for n in ADAYLAR:
    bolum = [0] * n
    for r in sayim:
        bolum[zlib.crc32(r["ip"].encode("utf-8")) % n] += r["count"]
    pay = max(bolum) / toplam
    oran = max(bolum) / (toplam / n)
    print(f"  {n:>5} {100 * pay:>18.2f}% {oran:>19.2f} {100 / n:>9.1f}%")
    olcum_yaz(IS, f"bolum_{n}_en_dolu_pay", round(100 * pay, 2), "%",
              f"anahtar=ip · CRC32 mod {n} · ideal %{100 / n:.1f} · en dolu ÷ ortalama {oran:.2f}")
spark.stop()
