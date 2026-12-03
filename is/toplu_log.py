# -*- coding: utf-8 -*-
"""TOPLU HAT — Şablon 1 (web sunucu logları)

ham JSON (S3) → kirli/tekrar sayımı → temizleme (karantina) → zenginleştirme + ip_bilgisi join
→ KVKK (ham IP işlenmiş katmana geçmez) → Parquet (tarih bölümlü) → Delta tablosu
→ iki toplu soru + explain() → çarpıklık ölçümü → servis deposu için özet tablo

Toplu sorular (grubun Aşama 1 K3 kararı):
  T1) Günün saatine ve haftanın gününe göre trafik nasıl değişiyor? (Türkiye saati: istek sayısı, 5xx oranı,
      ortalama süre — bot oranı T2'de, tekrar etmesin diye burada yok)
  T2) Trafiği kim üretiyor? En üst %1 IP'nin trafik payı + kurum türüne göre bot oranı
      (ve en çok 5xx üreten yollar)

Çalıştırma (önce toplu veri üretin):
  docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon log --toplu 3000000 --gun 14
  docker compose exec spark spark-submit is/toplu_log.py

Deneyler (her biri aynı veriyle; süreler --tekrar kez ölçülür, ortalaması kanit/olcumler.csv'ye yazılır):
  ... is/toplu_log.py --join sortmerge     # Z5 performans kararı: ÖNCE  (broadcast kapalı)
  ... is/toplu_log.py --join broadcast     # Z5 performans kararı: SONRA (küçük tablo her makineye gönderilir)
  ... is/toplu_log.py --birlestirme-yok    # Z4 küçük dosya problemi: dosya sayısı ve ortalama boyut ne oluyor?
  ... is/toplu_log.py --shuffle 64         # Z5 alternatif deney: shuffle bölüm sayısı
Çıktılar: kanit/olcumler.csv · kanit/explain-*.txt · analiz/veri/*.csv · s3a://islenmis/log/ · s3a://tablolar/log
Spark UI (iş çalışırken): http://localhost:4040 → ekran görüntüsünü kanit/spark-ui-*.png olarak kaydedin.
"""
import argparse
import os
import sys
import time
from functools import reduce

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

from ortak_log import (ALANLAR, ANALIZ_VERI, BOYUT_IP, HAM, KARANTINA, KRITIK, KVKK_TUZ, PARQUET, SEMA,
                       SONUC, TABLO, bot_mu, calistir, dosya_ozeti, explain_kaydet, kucuk_csv, mb,
                       olcum_yaz, oturum_ayarla, sure_olc, tr_haftagunu, tr_saat, tr_tarih, yol_kalibi)

IS = "toplu_log"


def baslik(metin):
    print(f"\n── {metin} " + "─" * max(4, 70 - len(metin)))


# ── 1. Kirli kayıt sayımı (Z10) ────────────────────────────────────────────
def kirli_say(spark):
    """Kusurlu kayıtları METİN düzeyinde sayar: alan hiç yok mu (eksik alan), var ama boş mu (null)?
    Şemayla okununca ikisi de null görünür; ayrımı yalnızca ham satırda yapabiliriz."""
    df = spark.read.text(HAM).select("value", F.from_json("value", SEMA).alias("o"))
    ifadeler = [F.count("*").alias("toplam")]
    herhangi = F.lit(False)
    for alan in ALANLAR:
        var = F.col("value").contains(f'"{alan}":')
        bos = F.col(f"o.{alan}").isNull()
        ifadeler.append(F.sum((~var).cast("int")).alias(f"{alan}|eksik"))
        ifadeler.append(F.sum((var & bos).cast("int")).alias(f"{alan}|bos"))
        herhangi = herhangi | ~var | bos
    ifadeler.append(F.sum(herhangi.cast("int")).alias("kusurlu"))
    r = df.agg(*ifadeler).first().asDict()

    print(f"  {'alan':<12} {'eksik alan':>11} {'boş değer':>11}")
    for alan in ALANLAR:
        e, b = r[f"{alan}|eksik"], r[f"{alan}|bos"]
        print(f"  {alan:<12} {e:>11,} {b:>11,}")
        if e:
            olcum_yaz(IS, f"kirli_eksik_alan_{alan}", e, "kayıt", "alan JSON satırında hiç yok")
        if b:
            olcum_yaz(IS, f"kirli_bos_deger_{alan}", b, "kayıt", "alan var, değeri null")
    olcum_yaz(IS, "kirli_toplam_kusurlu_satir", r["kusurlu"], "kayıt",
              f"toplam {r['toplam']:,} satırın %{100 * r['kusurlu'] / max(r['toplam'], 1):.3f}'i")
    return r


# ── Çarpıklık yardımcıları (Z3) ─────────────────────────────────────────────
def bolum_dengesi(df, anahtar, bolum=8, tuz=0):
    """Anahtarın hash'ine göre `bolum` parçaya dağıtınca en dolu parça ÷ ortalama (1.0 = mükemmel denge).
    tuz > 0 ise anahtarın sonuna 0..tuz-1 arası rastgele bir ek konur (tuzlama)."""
    k = F.col(anahtar).cast("string")
    if tuz:
        k = F.concat(k, F.lit("#"), (F.rand(seed=42) * tuz).cast("int").cast("string"))
    sayilar = [r["count"] for r in df.groupBy(F.pmod(F.hash(k), F.lit(bolum)).alias("b")).count().collect()]
    sayilar += [0] * (bolum - len(sayilar))
    return max(sayilar) / (sum(sayilar) / bolum)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    # Varsayılanlar grubun Aşama 2 kararlarıdır: join=broadcast (Z5), kodek=zstd (Z2)
    ap.add_argument("--join", default="broadcast", choices=["otomatik", "broadcast", "sortmerge"],
                    help="ip_bilgisi join stratejisi (Z5 deneyi)")
    ap.add_argument("--shuffle", type=int, default=None, help="spark.sql.shuffle.partitions (varsayılan: 8)")
    ap.add_argument("--tekrar", type=int, default=3, help="süre ölçümlerinde tekrar sayısı (en az 3)")
    ap.add_argument("--kodek", default="zstd", choices=["snappy", "zstd", "gzip"], help="Parquet sıkıştırması")
    ap.add_argument("--birlestirme-yok", action="store_true", help="tarih başına tek dosyada birleştirme (Z4 deneyi)")
    ap.add_argument("--ui-bekle", type=int, default=0,
                    help="iş bitince Spark UI'ı (localhost:4040) bu kadar saniye açık tut — ekran görüntüsü için")
    a = ap.parse_args()

    spark = SparkSession.builder.appName(f"toplu-log-{a.join}").getOrCreate()
    oturum_ayarla(spark)
    if a.shuffle:
        spark.conf.set("spark.sql.shuffle.partitions", a.shuffle)
    if a.join == "sortmerge":
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")   # broadcast kapalı → sort-merge join
    ayar = f"join={a.join} shuffle={spark.conf.get('spark.sql.shuffle.partitions')} kodek={a.kodek}"
    print(f"Ayarlar: {ayar}")

    # ── 1. Ham veri ─────────────────────────────────────────────────────────
    baslik("1. Ham veri (şema elle verildi)")
    t0 = time.perf_counter()
    ham = spark.read.schema(SEMA).json(HAM)
    n_ham = ham.count()
    ham_bayt, ham_dosya = dosya_ozeti(spark, HAM)
    olcum_yaz(IS, "ham_satir", n_ham, "satır")
    olcum_yaz(IS, "ham_okuma_sayma_suresi", round(time.perf_counter() - t0, 2), "s", "şema elle verildi")
    olcum_yaz(IS, "ham_json_boyutu", mb(ham_bayt), "MB", f"{ham_dosya} dosya")
    olcum_yaz(IS, "olay_basina_ortalama_bayt", round(ham_bayt / max(n_ham, 1), 1), "bayt/olay", "Z1 hacim hesabı için")

    # ── 2. Kirli kayıtlar ───────────────────────────────────────────────────
    baslik("2. Kirli kayıt sayımı (Z10)")
    kirli_say(spark)

    # ── 3. Tekrar eden olaylar ──────────────────────────────────────────────
    baslik("3. Tekrar eden olaylar (Z3 idempotentlik)")
    # Log olaylarının kimliği (id) yok → bütün alanlar birlikte anahtar. Tekrar eden satır bayt bayt aynıdır.
    tekil = ham.dropDuplicates().persist(StorageLevel.DISK_ONLY)
    n_tekil = tekil.count()
    olcum_yaz(IS, "tekrar_eden_olay", n_ham - n_tekil, "satır",
              f"%{100 * (n_ham - n_tekil) / max(n_ham, 1):.3f} · ayıklanmasaydı her sayım bu kadar şişerdi")

    # ── 4. Temizleme kararı ─────────────────────────────────────────────────
    baslik("4. Temizleme: kritik alanı boş olan → karantina")
    kirli_kosul = reduce(lambda x, y: x | y, [F.col(c).isNull() for c in KRITIK])
    tekil.filter(kirli_kosul).withColumn("neden", F.lit("kritik alan boş")) \
         .write.mode("overwrite").parquet(KARANTINA)
    n_karantina = spark.read.parquet(KARANTINA).count()
    olcum_yaz(IS, "karantina_kayit", n_karantina, "satır", f"kritik alanlar: {', '.join(KRITIK)} · {KARANTINA}")
    temiz = tekil.filter(~kirli_kosul)

    # ── 5. Zenginleştirme + boyut tablosu join + KVKK ───────────────────────
    baslik("5. Zenginleştirme + ip_bilgisi join + KVKK")
    ipb = spark.read.option("header", True).schema("ip STRING, ulke STRING, kurum_turu STRING").csv(BOYUT_IP)
    if a.join == "broadcast":
        ipb = F.broadcast(ipb)
    zengin = (temiz
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
              .withColumn("tarih", F.to_date("olay_zamani"))
              .withColumn("tr_saat", tr_saat(F.col("olay_zamani")))
              .withColumn("tr_gun", tr_haftagunu(F.col("olay_zamani")))
              .withColumn("yol_kalip", yol_kalibi(F.col("yol")))
              .withColumn("hata_5xx", F.col("durum") >= 500)
              .withColumn("bot", bot_mu(F.col("ajan")))
              .join(ipb, on="ip", how="left")
              .withColumn("ulke", F.coalesce("ulke", F.lit("bilinmiyor")))
              .withColumn("kurum_turu", F.coalesce("kurum_turu", F.lit("bilinmiyor")))
              # KVKK: ham IP buradan sonra yok
              .withColumn("ip_ag", F.regexp_replace("ip", r"\.\d+$", ".0"))
              .withColumn("ip_takma", F.substring(F.sha2(F.concat(F.col("ip"), F.lit(KVKK_TUZ)), 256), 1, 16))
              .drop("ip"))
    explain_kaydet(zengin, f"explain-1-zenginlestirme-{a.join}.txt")
    # TODO (Z5): explain-1'de join düğümü BroadcastHashJoin mi SortMergeJoin mi? Exchange'ler neden orada?
    ort, tum = sure_olc(lambda: calistir(zengin), a.tekrar)
    olcum_yaz(IS, "zenginlestirme_join_suresi", round(ort, 2), "s",
              f"{ayar} · tekrar={a.tekrar} · süreler={[round(x, 2) for x in tum]}")

    # ── 6. Parquet ──────────────────────────────────────────────────────────
    baslik("6. Parquet (tarih'e göre bölümlü)")
    yazilacak = zengin if a.birlestirme_yok else zengin.repartition("tarih")   # tarih başına tek dosya
    t0 = time.perf_counter()
    yazilacak.write.mode("overwrite").option("compression", a.kodek).partitionBy("tarih").parquet(PARQUET)
    olcum_yaz(IS, "parquet_yazma_suresi", round(time.perf_counter() - t0, 2), "s", ayar)
    pq_bayt, pq_dosya = dosya_ozeti(spark, PARQUET, ".parquet")
    duzen = "birleştirmesiz" if a.birlestirme_yok else "tarih başına birleştirilmiş"
    olcum_yaz(IS, "parquet_boyutu", mb(pq_bayt), "MB", f"{a.kodek} · ek sütunlar dahil (bkz. bicim_deneyi.py)")
    olcum_yaz(IS, "parquet_dosya_sayisi", pq_dosya, "dosya", duzen)
    olcum_yaz(IS, "parquet_ortalama_dosya", mb(pq_bayt / max(pq_dosya, 1)), "MB", duzen)

    # ── 7. Delta tablosu ────────────────────────────────────────────────────
    baslik("7. Delta tablosu (Z7 — ikinci yazma ve zaman yolculuğu: delta_deney.py)")
    (spark.read.parquet(PARQUET).repartition("tarih")
     .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .partitionBy("tarih").save(TABLO))
    spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation").show(truncate=False)
    tablo = spark.read.format("delta").load(TABLO)
    gun_sayisi = tablo.select("tarih").distinct().count()

    # ── 8. Toplu soru T1: saat ve haftanın günü deseni ──────────────────────
    baslik("8. T1 — Günün saatine ve haftanın gününe göre trafik (Türkiye saati)")
    t1 = (tablo.groupBy("tr_saat")
          .agg(F.count("*").alias("istek"),
               F.round(F.avg(F.col("hata_5xx").cast("int")), 4).alias("oran_5xx"),
               F.round(F.avg("sure_ms"), 1).alias("ort_sure_ms"))
          .withColumn("gunluk_ort_istek", F.round(F.col("istek") / F.lit(gun_sayisi), 1))
          .orderBy("tr_saat"))
    t1.show(24, truncate=False)
    kucuk_csv(t1, "t1_saatlik_trafik.csv")

    # Haftanın günü: o güne düşen SAAT sayısı ÷ 24 ile böl. Veri UTC gün sınırında başlayıp bittiği için
    # Türkiye saatinde ilk ve son gün yarım kalır (21 s + 3 s); takvim günü saymak o günü fazla sayar.
    t1_gun = (tablo.withColumn("tr_tarih", tr_tarih(F.col("olay_zamani")))
              .groupBy("tr_gun")
              .agg(F.count("*").alias("istek"),
                   (F.countDistinct("tr_tarih", "tr_saat") / 24).alias("gun_adedi"),
                   F.round(F.avg(F.col("hata_5xx").cast("int")), 4).alias("oran_5xx"),
                   F.round(F.avg("sure_ms"), 1).alias("ort_sure_ms"))
              .withColumn("gunluk_ort_istek", F.round(F.col("istek") / F.col("gun_adedi"), 1))
              .orderBy("tr_gun"))
    t1_gun.show(7, truncate=False)
    kucuk_csv(t1_gun, "t1_haftagunu_trafik.csv")
    kucuk_csv(tablo.groupBy("tr_gun", "tr_saat").count().withColumnRenamed("count", "istek")
              .orderBy("tr_gun", "tr_saat"), "t1_gun_saat.csv")

    # ── 9. Toplu soru T2: trafiği kim üretiyor? ─────────────────────────────
    baslik("9. T2 — Trafiği kim üretiyor? (en üst %1 IP · bot oranı · 5xx yolları)")
    ip_say = tablo.groupBy("ip_takma").count()
    n_ip = ip_say.count()
    ilk_k = max(1, -(-n_ip // 100))                     # en üst %1 = yukarı yuvarlanmış IP adedi
    ust = ip_say.orderBy(F.desc("count")).limit(ilk_k).agg(F.sum("count")).first()[0] or 0
    toplam_istek = tablo.count()
    olcum_yaz(IS, "t2_farkli_ip", n_ip, "IP", "ip_takma ile (ham IP yok)")
    olcum_yaz(IS, "t2_ilk_yuzde1_ip_payi", round(100 * ust / max(toplam_istek, 1), 2), "%",
              f"en çok istek yapan {ilk_k} IP (= %1) bütün isteklerin bu kadarını üretiyor")
    kucuk_csv(ip_say.orderBy(F.desc("count")).limit(50).withColumnRenamed("count", "istek"), "t2_ip_ilk50.csv")

    t2 = (tablo.filter(F.col("durum") >= 500)          # bu filtre Parquet okuyucusuna itilmeli (PushedFilters)
          .groupBy("yol_kalip").agg(F.count("*").alias("hata_5xx"))
          .orderBy(F.desc("hata_5xx")))
    explain_kaydet(t2, "explain-2-hata-yollari.txt")
    # TODO (Z2, Z5): explain-2'de PushedFilters ve ReadSchema satırlarını, her Exchange'in nedenini yorumlayın.
    ort, tum = sure_olc(lambda: t2.collect(), a.tekrar)
    olcum_yaz(IS, "t2_sorgu_suresi", round(ort, 2), "s", f"{ayar} · süreler={[round(x, 2) for x in tum]}")
    t2.show(15, truncate=False)

    yol_ozet = (tablo.groupBy("yol_kalip")
                .agg(F.count("*").alias("istek"),
                     F.sum(F.col("hata_5xx").cast("int")).alias("hata_5xx"),
                     F.round(F.avg("sure_ms"), 1).alias("ort_sure_ms"),
                     F.round(F.percentile_approx("sure_ms", 0.95), 1).alias("p95_sure_ms"))
                .withColumn("oran_5xx", F.round(F.col("hata_5xx") / F.col("istek"), 4))
                .orderBy(F.desc("hata_5xx")))
    kucuk_csv(yol_ozet, "t2_yol_ozet.csv")

    bot_kurum = (tablo.groupBy("kurum_turu")
                 .agg(F.count("*").alias("istek"),
                      F.round(F.avg(F.col("bot").cast("int")), 4).alias("bot_orani"))
                 .orderBy(F.desc("istek")))
    bot_kurum.show(truncate=False)
    kucuk_csv(bot_kurum, "t2_bot_kurum.csv")
    genel_bot = tablo.agg(F.avg(F.col("bot").cast("int"))).first()[0]
    olcum_yaz(IS, "bot_trafik_orani", round(100 * (genel_bot or 0), 2), "%", "ajanı bilinen istekler içinde")

    # ── 10. Çarpıklık (Z3) ──────────────────────────────────────────────────
    baslik("10. Bölüm anahtarı adayları — sıcak nokta ölçümü (Z3)")
    toplam = tablo.count()
    for anahtar in ["ip_takma", "yol_kalip", "tarih"]:
        en_buyuk = tablo.groupBy(anahtar).count().orderBy(F.desc("count")).first()
        olcum_yaz(IS, f"carpiklik_{anahtar}_en_buyuk_anahtar_payi", round(100 * en_buyuk["count"] / toplam, 2), "%",
                  f"en büyük anahtar: {en_buyuk[anahtar]}")
        olcum_yaz(IS, f"carpiklik_{anahtar}_en_dolu_bolum_orani", round(bolum_dengesi(tablo, anahtar), 2), "x",
                  "8 bölüm · en dolu ÷ ortalama")
    olcum_yaz(IS, "carpiklik_ip_takma_tuzlamali_bolum_orani", round(bolum_dengesi(tablo, "ip_takma", tuz=8), 2), "x",
              "8 bölüm · anahtar + 0..7 tuz · en dolu ÷ ortalama")

    # ── 10b. A1 alarm eşiği için normal düzey (akış hattına hazırlık) ───────
    baslik("10b. A1 eşiği — 5 dakikalık pencerelerde normal 5xx oranı")
    pencere = (tablo.groupBy(F.window("olay_zamani", "5 minutes"))
               .agg(F.count("*").alias("istek"), F.avg(F.col("hata_5xx").cast("int")).alias("oran")))
    # Veride iki ayrı küme var: normal pencereler (%0–%16) ve üreticinin koyduğu kesintiler (%76+).
    # OLAY sınırı (%50) bu boşluğun ortasıdır; eşik adaylarını bu ayrıma göre sayarız.
    OLAY = 0.5
    p = pencere.agg(F.count("*").alias("n"),
                    F.percentile_approx("oran", 0.5, 10000).alias("medyan"),
                    F.max(F.when(F.col("oran") < OLAY, F.col("oran"))).alias("normal_en_buyuk"),
                    F.min(F.when(F.col("oran") >= OLAY, F.col("oran"))).alias("olay_en_kucuk"),
                    F.sum((F.col("oran") >= OLAY).cast("int")).alias("olay_pencere"),
                    F.percentile_approx("istek", 0.5, 10000).alias("medyan_istek")).first()
    olcum_yaz(IS, "a1_pencere_sayisi", p["n"], "pencere", "5 dk · 14 gün")
    olcum_yaz(IS, "a1_pencere_5xx_medyan", round(100 * p["medyan"], 2), "%", "normal düzey")
    olcum_yaz(IS, "a1_normal_pencere_en_buyuk", round(100 * p["normal_en_buyuk"], 2), "%",
              "kesinti dışındaki en yüksek pencere (gece, az istekli pencerelerde gürültü)")
    olcum_yaz(IS, "a1_kesinti_pencere", p["olay_pencere"], "pencere",
              f"5xx oranı ≥ %{100 * OLAY:.0f} · en düşüğü %{100 * (p['olay_en_kucuk'] or 0):.1f}")
    for ad, esik in (("medyan_x2", 2 * p["medyan"]), ("sabit_20", 0.20)):
        yanlis = pencere.filter((F.col("oran") > esik) & (F.col("oran") < OLAY)).count()
        yakalanan = pencere.filter(F.col("oran") > esik).count() - yanlis
        olcum_yaz(IS, f"a1_esik_{ad}", round(100 * esik, 2), "%",
                  f"yakalanan kesinti penceresi {yakalanan}/{p['olay_pencere']} · yanlış alarm {yanlis} (14 günde)")
    olcum_yaz(IS, "a1_pencere_medyan_istek", p["medyan_istek"], "istek/5dk", "kitteki toplu verinin normal hızı")

    # ── 11. Servis deposu için özet (Z6) ────────────────────────────────────
    baslik("11. Servis özeti → MongoDB'ye yüklenecek (araclar/mongo_log.py)")
    servis = (tablo.groupBy("yol_kalip", "tarih", "tr_saat")
              .agg(F.count("*").alias("istek"),
                   F.sum(F.col("hata_5xx").cast("int")).alias("hata_5xx"),
                   F.round(F.avg("sure_ms"), 1).alias("ort_ms"),
                   F.round(F.percentile_approx("sure_ms", 0.95), 1).alias("p95_ms"))
              .withColumn("tarih", F.date_format("tarih", "yyyy-MM-dd")))
    servis.coalesce(1).write.mode("overwrite").parquet(SONUC + "servis_ozet/")
    print(f"  {servis.count():,} satır → {SONUC}servis_ozet/")

    tekil.unpersist()
    print(f"\n✓ Bitti. Ölçümler: kanit/olcumler.csv · grafik verisi: {ANALIZ_VERI}")
    if a.ui_bekle:
        print(f"  Spark UI {a.ui_bekle} s açık: http://localhost:4040", flush=True)
        time.sleep(a.ui_bekle)
    spark.stop()


if __name__ == "__main__":
    main()
