# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Şablon 1 (web sunucu logları): Kafka → temizleme + tekrar ayıklama → iki pencereli sorgu → çıktı

Akış soruları (TODO: kendi sorularınız; eşik ve süreleri senaryo kartınıza göre gerekçelendirin — Adım 11):
  A1) Son 5 dakikada 5xx hata oranı eşiği aştı mı?
      kayan pencere (5 dk, 1 dk adım) · "update" kipi → her tetikte güncel oran yazılır, uyarı beklemeden çıkar
  A2) Hangi yol en yavaş?
      sabit 1 dk pencere · yol kalıbına göre ortalama ve p95 süre · "append" kipi → pencere ancak watermark
      geçince kesinleşir ve BİR KEZ yazılır (gecikme ≈ pencere + watermark)

Çalıştırma (iki terminal — önce akış işi, "▶ başladı" yazınca üretici):
  docker compose exec spark spark-submit is/akis_log.py                       # konsola yazar
  docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon log --hiz 50

  docker compose exec spark spark-submit is/akis_log.py --cikti delta         # Delta + checkpoint (Z8 garanti)

🔴 Watermark deneyi (Adım 11.4) — aynı süre, iki geç veri oranı; her deneyin adı ayrı (checkpoint karışmasın):
  spark-submit is/akis_log.py --deney kart  --sure 480 --watermark "2 minutes"
  uretici.py --grup <kod> --sablon log --hiz 50 --sure 300                     # kartınızdaki geç oranı
  spark-submit is/akis_log.py --deney gec30 --sure 480 --watermark "2 minutes"
  uretici.py --grup <kod> --sablon log --hiz 50 --sure 300 --gec-orani 0.3
  → iş bitince kanit/olcumler.csv: okunan ileti · watermark'ın attığı satır · tekrar diye ayıklanan satır
    Üreticinin yazdığı "toplam N olay" ile karşılaştırın (tekrar eden iletiler N'ye dahil değildir).

Yeniden başlatma deneyi (Adım 11.5):
  spark-submit is/akis_log.py --cikti delta --deney yb     → çalışırken Ctrl+C → AYNI komutu yeniden çalıştırın
  spark-submit is/akis_kontrol.py --deney yb                → pencere iki kez yazıldı mı, olay kayboldu mu?

Konu tasarımı (Adım 11.1): üretici iletileri `ip` anahtarıyla gönderir → aynı IP hep aynı bölüme düşer
(sıra garantisi IP başına geçerlidir). Bölüm başına ileti sayısını görmek için:
  docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic web-loglari
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.streaming import StreamingQueryListener

from ortak_log import olcum_yaz, oturum_ayarla, yol_kalibi

IS = "akis_log"
KONU = "web-loglari"
SEMA_DDL = ("olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, "
            "bayt LONG, sure_ms DOUBLE, ajan STRING")


# ── Ölçüm dinleyicisi: her mikro-yığının ilerleme raporunu toplar ────────────
class OlcumDinleyici(StreamingQueryListener):
    """Spark'ın her yığın için verdiği ilerleme raporundan (StreamingQueryProgress) sayıları toplar:
       okunan ileti · watermark yüzünden atılan satır · tekrar diye ayıklanan satır · tetik süresi."""

    def __init__(self):
        self.toplam = {}

    def onQueryStarted(self, event):
        print(f"▶ başladı: {event.name}")

    def onQueryProgress(self, event):
        p = event.progress
        d = self.toplam.setdefault(p.name, {"okunan": 0, "watermark_atilan": 0, "tekrar_atilan": 0,
                                            "yigin": 0, "tetik_ms": 0})
        d["okunan"] += p.numInputRows
        for op in p.stateOperators:
            d["watermark_atilan"] += op.numRowsDroppedByWatermark
            d["tekrar_atilan"] += (op.customMetrics or {}).get("numDroppedDuplicateRows", 0)
        if p.numInputRows:
            d["yigin"] += 1
            d["tetik_ms"] += (p.durationMs or {}).get("triggerExecution", 0)
        print(f"  [{p.name} #{p.batchId}] okunan={p.numInputRows} · toplam okunan={d['okunan']} · "
              f"watermark'ın attığı={d['watermark_atilan']} · tekrar={d['tekrar_atilan']}")

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass

    def ozet_yaz(self, deney, aciklama):
        for ad, d in self.toplam.items():
            ort_tetik = round(d["tetik_ms"] / d["yigin"]) if d["yigin"] else 0
            olcum_yaz(IS, f"{ad}_okunan_ileti", d["okunan"], "ileti", f"deney={deney} · {aciklama}")
            olcum_yaz(IS, f"{ad}_watermark_atilan", d["watermark_atilan"], "satır",
                      f"deney={deney} · okunanın %{100 * d['watermark_atilan'] / max(d['okunan'], 1):.2f}'i")
            olcum_yaz(IS, f"{ad}_tekrar_ayiklanan", d["tekrar_atilan"], "satır", f"deney={deney}")
            olcum_yaz(IS, f"{ad}_ortalama_tetik_suresi", ort_tetik, "ms",
                      f"deney={deney} · uyarı gecikmesi ≈ tetik aralığı + bu süre")


def delta_var(oturum, yol):
    jvm = oturum._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol + "/_delta_log")
    return p.getFileSystem(oturum._jsc.hadoopConfiguration()).exists(p)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cikti", default="konsol", choices=["konsol", "delta"])
    ap.add_argument("--deney", default="ana", help="deney adı: checkpoint ve tablo yolları buna göre ayrılır")
    # TODO (Z8): bu üç değer bir KARARDIR. Senaryo kartınızdaki uyarı süresi, geç veri gecikmesi ve kayıp
    #            sınırına göre seçin; neden bu değerler olduğunu ve neyden ödün verdiğinizi raporda yazın.
    ap.add_argument("--watermark", default="2 minutes", help="geç olayı ne kadar bekleyelim?")
    ap.add_argument("--tetik", default="10 seconds", help="mikro-yığın aralığı (uyarı gecikmesinin alt sınırı)")
    ap.add_argument("--esik", type=float, default=0.10,
                    help="A1 alarm eşiği (5xx oranı). Toplu hattaki NORMAL orana göre gerekçelendirin")
    ap.add_argument("--baslangic", default="latest", choices=["latest", "earliest"],
                    help="checkpoint YOKKEN Kafka'nın neresinden başlansın (varsa checkpoint kazanır)")
    ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra kendiliğinden dursun (0 = Ctrl+C)")
    ap.add_argument("--aciklama", default="", help="ölçüm satırına eklenecek not (ör. 'gec-orani=0.3')")
    a = ap.parse_args()

    spark = SparkSession.builder.appName(f"akis-log-{a.deney}").getOrCreate()
    oturum_ayarla(spark)
    dinleyici = OlcumDinleyici()
    spark.streams.addListener(dinleyici)

    kok_tablo = f"s3a://tablolar/akis_log_{a.deney}"
    kok_cp = f"s3a://islenmis/_checkpoint/akis_log_{a.deney}"

    # ── 1. Kafka'dan oku ────────────────────────────────────────────────────
    ham = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:29092")
           .option("subscribe", KONU)
           .option("startingOffsets", a.baslangic)
           .load())

    # ── 2. Ayrıştır, temizle, tekrarları ayıkla ─────────────────────────────
    olaylar = (ham.select(F.col("value").cast("string").alias("json"),
                          F.col("timestamp").alias("kafka_zamani"))
               .withColumn("o", F.from_json("json", SEMA_DDL))
               .select("json", "kafka_zamani", "o.*")
               # Olay kimliği yok: tekrar eden ileti bayt bayt aynı olduğu için ham iletinin özeti kimlik olur
               .withColumn("olay_id", F.sha2("json", 256))
               .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
               # Z10: zamanı, durumu ya da yolu olmayan ileti iki soruya da cevap veremez
               .filter(F.col("olay_zamani").isNotNull() & F.col("durum").isNotNull() & F.col("yol").isNotNull())
               .withColumn("yol_kalip", yol_kalibi(F.col("yol")))
               .withWatermark("olay_zamani", a.watermark)
               # H3/H11 idempotentlik: aynı ileti watermark süresi içinde ikinci kez gelirse atılır
               .dropDuplicatesWithinWatermark(["olay_id"]))

    # ── 3. A1: kayan pencerede 5xx oranı ────────────────────────────────────
    a1 = (olaylar.groupBy(F.window("olay_zamani", "5 minutes", "1 minute").alias("pencere"))
          .agg(F.count("*").alias("istek"),
               F.sum((F.col("durum") >= 500).cast("int")).alias("hata_5xx"))
          .select(F.col("pencere.start").alias("baslangic"), F.col("pencere.end").alias("bitis"),
                  "istek", "hata_5xx")
          .withColumn("oran", F.round(F.col("hata_5xx") / F.col("istek"), 4))
          .withColumn("alarm", F.col("oran") > F.lit(a.esik)))

    # ── 4. A2: sabit 1 dk pencerede en yavaş yollar ─────────────────────────
    a2 = (olaylar.filter(F.col("sure_ms").isNotNull())
          .groupBy(F.window("olay_zamani", "1 minute").alias("pencere"), "yol_kalip")
          .agg(F.count("*").alias("istek"),
               F.round(F.avg("sure_ms"), 1).alias("ort_ms"),
               F.round(F.percentile_approx("sure_ms", 0.95), 1).alias("p95_ms"))
          .select(F.col("pencere.start").alias("baslangic"), F.col("pencere.end").alias("bitis"),
                  "yol_kalip", "istek", "ort_ms", "p95_ms"))

    # ── 5. Çıktı ────────────────────────────────────────────────────────────
    print(f"Ayarlar: watermark={a.watermark} · tetik={a.tetik} · eşik={a.esik} · çıktı={a.cikti} · deney={a.deney}")
    print("A2 pencereleri watermark geçince görünür (≈ 1 dk + watermark sonra).")
    if a.cikti == "konsol":
        (a1.writeStream.queryName("a1_5xx").outputMode("update").format("console")
         .option("truncate", False).option("numRows", 10).trigger(processingTime=a.tetik).start())
        (a2.writeStream.queryName("a2_yavas_yol").outputMode("append").format("console")
         .option("truncate", False).option("numRows", 15).trigger(processingTime=a.tetik).start())
    else:
        yol_a1, yol_a2 = f"{kok_tablo}/a1_5xx", f"{kok_tablo}/a2_yavas_yol"

        def a1_yaz(df, yigin_no):
            # foreachBatch tek başına "en az bir kez"dir: çöküşten sonra aynı yığın yeniden işlenebilir.
            # MERGE pencere başlangıcına göre üzerine yazdığı için tekrar işlemek sonucu değiştirmez (idempotent).
            oturum = df.sparkSession
            df = df.withColumn("guncelleme", F.current_timestamp()).persist()
            if not delta_var(oturum, yol_a1):
                df.write.format("delta").mode("append").save(yol_a1)
            else:
                df.createOrReplaceTempView("a1_yeni")
                oturum.sql(f"""MERGE INTO delta.`{yol_a1}` AS h USING a1_yeni AS y
                               ON h.baslangic = y.baslangic
                               WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
            for r in df.filter("alarm").collect():
                print(f"  🚨 yığın {yigin_no}: {r['baslangic']} – {r['bitis']} · 5xx oranı %{100 * r['oran']:.1f} "
                      f"(eşik %{100 * a.esik:g}) · {r['istek']} istek")
            df.unpersist()

        (a1.writeStream.queryName("a1_5xx").outputMode("update").foreachBatch(a1_yaz)
         .option("checkpointLocation", f"{kok_cp}/a1").trigger(processingTime=a.tetik).start())
        # Delta akış çıktısı her yığını yığın numarasıyla tek commit olarak yazar → yeniden işlenen yığın atlanır
        (a2.writeStream.queryName("a2_yavas_yol").outputMode("append").format("delta")
         .option("checkpointLocation", f"{kok_cp}/a2").trigger(processingTime=a.tetik).start(yol_a2))
        print(f"Çıktı: {yol_a1} · {yol_a2}\nCheckpoint: {kok_cp}/")

    aciklama = f"watermark={a.watermark} tetik={a.tetik} {a.aciklama}".strip()
    try:
        spark.streams.awaitAnyTermination(a.sure) if a.sure else spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nCtrl+C — ölçümler yazılıyor…")
        dinleyici.ozet_yaz(a.deney, aciklama + " · Ctrl+C ile durduruldu")
        raise SystemExit(0)
    for q in spark.streams.active:
        q.stop()
    time.sleep(2)   # son ilerleme raporları dinleyiciye ulaşsın
    dinleyici.ozet_yaz(a.deney, aciklama)
    spark.stop()


if __name__ == "__main__":
    main()
