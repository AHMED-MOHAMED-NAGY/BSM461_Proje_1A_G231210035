# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Şablon 1 (web sunucu logları): Kafka → temizleme + tekrar ayıklama → iki pencereli sorgu → çıktı

Akış soruları (grubun Aşama 1 K3 kararı; eşik ve süreler senaryo kartına göre — rapor Bölüm 8):
  A1) Son 5 dakikada 5xx hata oranı normal düzeyi aştı mı (eşik %20)? Trafik normalin 4 katını aştı mı?
      kayan pencere (5 dk, 1 dk adım) · "update" kipi → her tetikte güncel oran yazılır, uyarı beklemeden çıkar
  A2) Her tamamlanan dakikada en yavaş yollar hangileri?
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
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.streaming import StreamingQueryListener

from ortak_log import olcum_yaz, oturum_ayarla, yol_kalibi


def _zaman(iso):
    """İlerleme raporundaki zaman damgası ('2026-12-04T23:08:03.160Z') → saniye."""
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def _yuzdelik(degerler, p):
    s = sorted(degerler)
    return s[min(len(s) - 1, max(0, int(round(p / 100 * len(s))) - 1))] if s else 0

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
                                            "yigin": 0, "tetik_ms": 0, "sureler": [], "gecikmeler": [],
                                            "hizlar": [], "onceki_baslangic": None})
        d["okunan"] += p.numInputRows
        for op in p.stateOperators:
            d["watermark_atilan"] += op.numRowsDroppedByWatermark
            d["tekrar_atilan"] += (op.customMetrics or {}).get("numDroppedDuplicateRows", 0)
        sure = (p.durationMs or {}).get("triggerExecution", 0)
        baslangic = _zaman(p.timestamp)
        if p.numInputRows:
            d["yigin"] += 1
            d["tetik_ms"] += sure
            d["sureler"].append(sure)
            if p.processedRowsPerSecond:
                d["hizlar"].append(p.processedRowsPerSecond)
            # Uyarı gecikmesinin üst sınırı: önceki yığın ofsetleri okuduktan hemen sonra Kafka'ya gelen olay,
            # bu yığında işlenir ve bu yığın bitince sonuca yansır → (bu başlangıç − önceki başlangıç) + bu süre
            # Yalnızca art arda iki dolu yığın arasında ölçülür (üretici başlamadan önceki boş bekleme sayılmaz)
            if d["onceki_baslangic"] is not None and d.get("onceki_dolu"):
                d["gecikmeler"].append(1000 * (baslangic - d["onceki_baslangic"]) + sure)
        d["onceki_baslangic"] = baslangic
        d["onceki_dolu"] = bool(p.numInputRows)
        parca = {k: v for k, v in (p.durationMs or {}).items() if k != "triggerExecution" and v}
        for k, v in parca.items():
            d.setdefault("parcalar", {}).setdefault(k, []).append(v)
        print(f"  [{p.name} #{p.batchId}] okunan={p.numInputRows} · süre={sure} ms {parca} · "
              f"toplam okunan={d['okunan']} · watermark'ın attığı={d['watermark_atilan']} · tekrar={d['tekrar_atilan']}")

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
            if d["sureler"]:
                olcum_yaz(IS, f"{ad}_yigin_suresi_p95", _yuzdelik(d["sureler"], 95), "ms",
                          f"deney={deney} · {d['yigin']} dolu yığın · en büyük {max(d['sureler'])} ms")
            if d["gecikmeler"]:
                olcum_yaz(IS, f"{ad}_uyari_gecikmesi_p95", round(_yuzdelik(d["gecikmeler"], 95)), "ms",
                          f"deney={deney} · üst sınır = yığın aralığı + yığın süresi · en büyük "
                          f"{round(max(d['gecikmeler']))} ms · kartın sınırı 5000 ms")
            if d["hizlar"]:
                olcum_yaz(IS, f"{ad}_islenen_satir_hizi", round(sum(d["hizlar"]) / len(d["hizlar"])), "satır/s",
                          f"deney={deney} · yığın başına ortalama · en büyük {round(max(d['hizlar']))}")
            if d.get("parcalar"):
                ort = {k: round(sum(v) / len(v)) for k, v in d["parcalar"].items()}
                olcum_yaz(IS, f"{ad}_yigin_suresi_dagilimi", ort.get("addBatch", 0), "ms",
                          f"deney={deney} · addBatch (hesap + çıktı yazma) ortalaması · bütün parçalar: {ort}")


def alarm_ozeti(bildirilen, a):
    if a.cikti != "delta":
        return
    hata = sum(1 for _, al, _ in bildirilen if al)
    tepe = sum(1 for _, _, tp in bildirilen if tp)
    olcum_yaz(IS, "a1_alarm_bildirimi", len(bildirilen), "alarm",
              f"deney={a.deney} · 5xx eşiği {hata} · tepe bayrağı {tepe} · eşik %{100 * a.esik:g} · "
              f"tepe > {a.normal_hiz:g}×{a.tepe_carpani:g} olay/s {a.aciklama}".strip())


def delta_var(oturum, yol):
    jvm = oturum._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol + "/_delta_log")
    return p.getFileSystem(oturum._jsc.hadoopConfiguration()).exists(p)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cikti", default="konsol", choices=["konsol", "delta"])
    ap.add_argument("--deney", default="ana", help="deney adı: checkpoint ve tablo yolları buna göre ayrılır")
    # Kararlar (rapor Bölüm 8.2): watermark = kartın en büyük gecikmesi (2 dk); tetik ≤ 5 s uyarı sınırına göre
    # ölçülerek seçildi; eşik = toplu hattaki 5 dk pencerelerden %20 (normal en yüksek %15.45, kesinti ≥ %76.2).
    ap.add_argument("--watermark", default="2 minutes", help="geç olayı ne kadar bekleyelim?")
    ap.add_argument("--tetik", default="2 seconds",
                    help="uyarı yolu (a1_alarm) ve A2'nin mikro-yığın aralığı (uyarı gecikmesinin alt sınırı)")
    ap.add_argument("--kayit-tetik", default="10 seconds",
                    help="A1 kayıt yolunun (Delta MERGE) aralığı — MERGE birkaç saniye sürdüğü için uyarıdan ayrı")
    ap.add_argument("--esik", type=float, default=0.20,
                    help="A1 alarm eşiği (5xx oranı) — toplu hatta ölçülen normal düzeye göre (Bölüm 8.2)")
    ap.add_argument("--normal-hiz", type=float, default=50,
                    help="A1 tepe bayrağı: NORMAL olay/s. Kitte üreticinin --hiz değeri; üretimde kartın 300 olay/s'i")
    ap.add_argument("--tepe-carpani", type=float, default=4,
                    help="A1 tepe bayrağı: kartın tepe çarpanı — pencere hızı normal × bu çarpanı aşarsa bayrak")
    ap.add_argument("--baslangic", default="latest", choices=["latest", "earliest"],
                    help="checkpoint YOKKEN Kafka'nın neresinden başlansın (varsa checkpoint kazanır)")
    # Grubun kararı (Bölüm 8.2, ölçümle): checkpoint yerel diskte, durum 3 bölüm. S3'te yığın 13–23 s sürdü.
    ap.add_argument("--checkpoint", default="yerel", choices=["s3", "yerel"],
                    help="checkpoint ve durum deposu nerede: yerel disk (/checkpoint, Docker birimi) ya da "
                         "s3 (s3a://islenmis/_checkpoint) — Z8 gecikme deneyi")
    ap.add_argument("--durum-bolum", type=int, default=3,
                    help="durumlu işlemlerin bölüm sayısı (spark.sql.shuffle.partitions); checkpoint ilk "
                         "açıldığında sabitlenir. 3 = Kafka bölüm sayısı")
    ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra kendiliğinden dursun (0 = Ctrl+C)")
    ap.add_argument("--aciklama", default="", help="ölçüm satırına eklenecek not (ör. 'gec-orani=0.3')")
    a = ap.parse_args()

    spark = SparkSession.builder.appName(f"akis-log-{a.deney}").getOrCreate()
    oturum_ayarla(spark)
    dinleyici = OlcumDinleyici()
    spark.streams.addListener(dinleyici)

    if a.durum_bolum:
        spark.conf.set("spark.sql.shuffle.partitions", a.durum_bolum)
    kok_tablo = f"s3a://tablolar/akis_log_{a.deney}"
    kok_cp = (f"s3a://islenmis/_checkpoint/akis_log_{a.deney}" if a.checkpoint == "s3"
              else f"file:///checkpoint/akis_log_{a.deney}")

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
               F.sum((F.col("durum") >= 500).cast("int")).alias("hata_5xx"),
               F.min("olay_zamani").alias("ilk_olay"),
               F.max("olay_zamani").alias("son_olay"))
          .select(F.col("pencere.start").alias("baslangic"), F.col("pencere.end").alias("bitis"),
                  "istek", "hata_5xx", "ilk_olay", "son_olay")
          .withColumn("oran", F.round(F.col("hata_5xx") / F.col("istek"), 4))
          # Olgun pencere: içindeki olaylar en az 4 dakikayı kapsıyor (ilk olay → son olay). Eşik toplu hatta TAM
          # 5 dk'lık pencerelerle seçildi; az veriyle karşılaştırmak yanlış alarm verir. Ölçtük: (1) yeni açılmış
          # pencere 1 dk'lık veriyle her 10 dakikadaki küçük hata kıpırtısında %28.6 gösterdi (98 istek);
          # (2) iş başlarken yalnızca 3 geç olay içeren pencere %33.3 gösterdi.
          .withColumn("kapsam_sn", F.least(F.lit(300), F.greatest(F.lit(1), F.col("son_olay").cast("long")
                                                                  - F.col("ilk_olay").cast("long") + 1)))
          .withColumn("olgun", F.col("kapsam_sn") >= 240)
          .withColumn("alarm", F.col("olgun") & (F.col("oran") > F.lit(a.esik)))
          # İkinci bayrak (göreli): pencerenin olay/s hızı normal hız × tepe çarpanını aştı mı?
          # Sabit 1 200 olay/s kitte hiç tetiklenmezdi (hızı --hiz ile biz seçiyoruz).
          .withColumn("hiz", F.round(F.col("istek") / F.col("kapsam_sn"), 1))
          .withColumn("tepe_asimi", F.col("olgun") & (F.col("hiz") > F.lit(a.normal_hiz * a.tepe_carpani))))

    # ── 4. A2: sabit 1 dk pencerede en yavaş yollar ─────────────────────────
    a2 = (olaylar.filter(F.col("sure_ms").isNotNull())
          .groupBy(F.window("olay_zamani", "1 minute").alias("pencere"), "yol_kalip")
          .agg(F.count("*").alias("istek"),
               F.round(F.avg("sure_ms"), 1).alias("ort_ms"),
               F.round(F.percentile_approx("sure_ms", 0.95), 1).alias("p95_ms"))
          .select(F.col("pencere.start").alias("baslangic"), F.col("pencere.end").alias("bitis"),
                  "yol_kalip", "istek", "ort_ms", "p95_ms"))

    # ── 5. Çıktı ────────────────────────────────────────────────────────────
    print(f"Ayarlar: watermark={a.watermark} · tetik={a.tetik} · eşik={a.esik} · tepe bayrağı > "
          f"{a.normal_hiz:g}×{a.tepe_carpani:g} olay/s · çıktı={a.cikti} · checkpoint={a.checkpoint} · durum bölümü="
          f"{spark.conf.get('spark.sql.shuffle.partitions')} · deney={a.deney}")
    print("A2 pencereleri watermark geçince görünür (≈ 1 dk + watermark sonra).")
    bildirilen = set()   # aynı pencere için tek alarm (update kipi pencereyi her yığında yeniden verir)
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
            df = df.withColumn("guncelleme", F.current_timestamp())
            if not delta_var(oturum, yol_a1):
                df.write.format("delta").mode("append").save(yol_a1)
            else:
                df.createOrReplaceTempView("a1_yeni")
                oturum.sql(f"""MERGE INTO delta.`{yol_a1}` AS h USING a1_yeni AS y
                               ON h.baslangic = y.baslangic
                               WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

        # Kayıt yolu: A1'in bütün pencereleri Delta'ya MERGE (servis ve pano için). MERGE S3'te birkaç saniye
        # sürdüğü için uyarıyı bu yola bağlamadık; kendi (daha seyrek) tetiğiyle çalışır.
        (a1.writeStream.queryName("a1_5xx").outputMode("update").foreachBatch(a1_yaz)
         .option("checkpointLocation", f"{kok_cp}/a1").trigger(processingTime=a.kayit_tetik).start())

        # Uyarı yolu: yalnızca bayrağı kalkan pencereler → ekrana ve Kafka'daki `alarmlar` konusuna.
        # Delta'ya yazmadığı için yığın kısa kalır; kartın "cevap en geç 5 s" koşulu bu yol için ölçülür.

        def alarm_yaz(df, yigin_no):
            satirlar = [r for r in df.collect() if (r["baslangic"], r["alarm"], r["tepe_asimi"]) not in bildirilen]
            for r in satirlar:
                bildirilen.add((r["baslangic"], r["alarm"], r["tepe_asimi"]))
                neden = []
                if r["alarm"]:
                    neden.append(f"5xx oranı %{100 * r['oran']:.1f} > eşik %{100 * a.esik:g}")
                if r["tepe_asimi"]:
                    neden.append(f"hız {r['hiz']} olay/s > {a.normal_hiz:g} × {a.tepe_carpani:g}")
                print(f"  🚨 ALARM yığın {yigin_no}: {r['baslangic']} – {r['bitis']} · {' · '.join(neden)} · "
                      f"{r['istek']} istek", flush=True)
            if satirlar:
                yeni = df.sparkSession.createDataFrame(satirlar, df.schema)
                (yeni.select(F.to_json(F.struct("*")).alias("value")).write.format("kafka")
                 .option("kafka.bootstrap.servers", "kafka:29092").option("topic", "alarmlar").save())

        (a1.filter("alarm OR tepe_asimi").writeStream.queryName("a1_alarm").outputMode("update")
         .foreachBatch(alarm_yaz).option("checkpointLocation", f"{kok_cp}/a1_alarm")
         .trigger(processingTime=a.tetik).start())
        # A2 iki yoldan cevaplanır (kartın "5 s" koşulu ile watermark çelişir — rapor Bölüm 8.2):
        #  • anlık yol (a2_anlik): update kipi → içinde bulunduğumuz dakikanın şu ana kadarki değerleri her 2 s'de
        #    Kafka'daki `yavas_yollar` konusuna; geç olay gelince değişebilir (kesin değil).
        #  • kesin yol (a2_yavas_yol): append kipi → dakika watermark geçince BİR KEZ, değişmeyen sonuç Delta'ya.
        #    Delta akış çıktısı her yığını yığın numarasıyla tek commit yazar → yeniden işlenen yığın atlanır.
        #    Zaman kritik olmadığı için kayıt tetiğiyle (10 s) çalışır: 2 s'de 6 dk 40 s'de 202 commit vardı.
        (a2.select(F.to_json(F.struct("*")).alias("value"))
         .writeStream.queryName("a2_anlik").outputMode("update").format("kafka")
         .option("kafka.bootstrap.servers", "kafka:29092").option("topic", "yavas_yollar")
         .option("checkpointLocation", f"{kok_cp}/a2_anlik").trigger(processingTime=a.tetik).start())
        (a2.withColumn("yazilma", F.current_timestamp())     # kesin cevabın gecikmesi = yazilma − bitis
         .writeStream.queryName("a2_yavas_yol").outputMode("append").format("delta")
         .option("checkpointLocation", f"{kok_cp}/a2").trigger(processingTime=a.kayit_tetik).start(yol_a2))
        print(f"Çıktı: {yol_a1} · {yol_a2} · Kafka 'alarmlar', 'yavas_yollar'\nCheckpoint: {kok_cp}/")

    aciklama = (f"watermark={a.watermark} tetik={a.tetik} checkpoint={a.checkpoint} "
                f"durum_bolum={spark.conf.get('spark.sql.shuffle.partitions')} {a.aciklama}").strip()
    try:
        spark.streams.awaitAnyTermination(a.sure) if a.sure else spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nCtrl+C — ölçümler yazılıyor…")
        dinleyici.ozet_yaz(a.deney, aciklama + " · Ctrl+C ile durduruldu")
        alarm_ozeti(bildirilen, a)
        raise SystemExit(0)
    for q in spark.streams.active:
        q.stop()
    time.sleep(2)   # son ilerleme raporları dinleyiciye ulaşsın
    dinleyici.ozet_yaz(a.deney, aciklama)
    alarm_ozeti(bildirilen, a)
    spark.stop()


if __name__ == "__main__":
    main()
