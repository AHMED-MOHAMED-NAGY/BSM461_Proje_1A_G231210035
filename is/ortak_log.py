# -*- coding: utf-8 -*-
"""Şablon 1 (web logları) işlerinin ORTAK parçaları: adresler, şema, yardımcı ifadeler, ölçüm kaydı.

Bu dosyayı is/ klasörüne koyun; toplu_log.py, bicim_deneyi.py, delta_deney.py ve akis_log.py bunu kullanır.

📏 Ölçüm kuralı (yönerge Bölüm 4): rapordaki her sayı kanit/olcumler.csv dosyasında olmalı.
   Bütün işler ölçümlerini bu dosyaya EKLER (eski satırları silmez). Sütunlar:
   zaman · is · olcum · deger · birim · aciklama
"""
import csv
import os
import statistics
import time
from datetime import datetime

from pyspark.sql import functions as F, types as T

# ── Adresler ───────────────────────────────────────────────────────────────
HAM = os.environ.get("LOG_HAM", "s3a://ham/log/")                          # üreticinin yazdığı JSON satırları
BOYUT_IP = os.environ.get("LOG_BOYUT_IP", "s3a://ham/boyut/log/ip_bilgisi.csv")
PARQUET = os.environ.get("LOG_PARQUET", "s3a://islenmis/log/")              # temiz + zenginleştirilmiş olaylar
KARANTINA = os.environ.get("LOG_KARANTINA", "s3a://islenmis/log_karantina/")  # kullanılamayan (kirli) kayıtlar
TABLO = os.environ.get("LOG_TABLO", "s3a://tablolar/log")                   # Delta tablosu
SONUC = os.environ.get("LOG_SONUC", "s3a://islenmis/log_sonuc/")            # küçük sonuç tabloları (servis deposu için)

KANIT = os.environ.get("KANIT", "/kit/kanit")                  # ölçümler, explain çıktıları
ANALIZ_VERI = os.environ.get("ANALIZ_VERI", "/kit/analiz/veri")  # grafik çizilecek küçük CSV'ler

# ── Şema (H2: elle verilen şema, çıkarımın fazladan okumasını önler) ─────────
ALANLAR = ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("ip", T.StringType()),
    T.StructField("yontem", T.StringType()),
    T.StructField("yol", T.StringType()),
    T.StructField("durum", T.IntegerType()),
    T.StructField("bayt", T.LongType()),
    T.StructField("sure_ms", T.DoubleType()),
    T.StructField("ajan", T.StringType()),
])

# TODO (Z10): bu liste bir KARARDIR — raporda gerekçelendirin.
# Bu alanlardan biri boşsa kayıt hiçbir soruya cevap veremez → karantinaya alınır.
# Diğer alanlar (yontem, bayt, ajan) boşsa kayıt tutulur; o alanı kullanan hesaplar boş değeri atlar.
KRITIK = ["olay_zamani", "ip", "yol", "durum", "sure_ms"]

# KVKK (Z10): IP adresi kişisel veridir. İşlenmiş katmana ham IP geçmez; yerine iki sütun yazılır:
#   ip_ag    → son bölüm sıfırlanmış ağ adresi (10.4.7.123 → 10.4.7.0)
#   ip_takma → tuzlu SHA-256 özetinin ilk 16 karakteri (takma ad; anonim değil, aynı IP hep aynı değeri alır)
# Tuz açık depoya KONMAZ: .env dosyasında (gitignore'da) tutulur, depoda yalnızca .env.example bulunur.
KVKK_TUZ = os.environ.get("KVKK_TUZ", "").strip()
if not KVKK_TUZ:
    raise RuntimeError(
        "KVKK_TUZ ortam değişkeni tanımlı değil! "
        "Depo kökünde .env.example dosyasını .env olarak kopyalayıp KVKK_TUZ değerini girin "
        "ve kapsayıcıyı yeniden başlatın (docker compose up -d)."
    )


# ── Yardımcı ifadeler ──────────────────────────────────────────────────────
def yol_kalibi(c):
    """/urun/123 → /urun/{id}. Yüzlerce farklı ürün yolunu tek kalıpta toplar (yoksa 'en yavaş yol' anlamsızlaşır)."""
    return F.regexp_replace(c, r"/[0-9]+$", "/{id}")


def bot_mu(c):
    """Kullanıcı ajanına göre bot mu? (Googlebot, curl…) — ajan boşsa sonuç da boş (null) olur."""
    return F.lower(c).rlike("bot|curl|spider|crawl")


def tr_saat(c):
    """UTC zaman damgasından Türkiye saati (0–23). Oturum saat dilimi UTC olmalı (her işin başında ayarlanır)."""
    return F.hour(F.from_utc_timestamp(c, "Europe/Istanbul"))


def tr_haftagunu(c):
    """UTC zaman damgasından Türkiye saatine göre haftanın günü: 1 = Pazartesi … 7 = Pazar."""
    return ((F.dayofweek(F.from_utc_timestamp(c, "Europe/Istanbul")) + 5) % 7) + 1


def tr_tarih(c):
    """UTC zaman damgasından Türkiye saatine göre takvim günü (haftanın günü ortalamaları için)."""
    return F.to_date(F.from_utc_timestamp(c, "Europe/Istanbul"))


def oturum_ayarla(spark):
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")   # tarih bölümleri üreticinin dizinleriyle (UTC) aynı olsun


# ── Ölçüm kaydı ────────────────────────────────────────────────────────────
def olcum_yaz(is_adi, olcum, deger, birim, aciklama=""):
    """Bir ölçümü kanit/olcumler.csv dosyasına ekler ve ekrana yazar."""
    os.makedirs(KANIT, exist_ok=True)
    yol = os.path.join(KANIT, "olcumler.csv")
    yeni = not os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["zaman", "is", "olcum", "deger", "birim", "aciklama"])
        w.writerow([datetime.now().strftime("%Y-%m-%d %H:%M:%S"), is_adi, olcum, deger, birim, aciklama])
    print(f"  📏 {olcum}: {deger} {birim}  {aciklama}")


def sure_olc(fonk, tekrar=3):
    """fonk'u `tekrar` kez çalıştırır → (ortalama saniye, bütün süreler). Yönerge: en az üç kez çalıştırın."""
    sureler = []
    for _ in range(tekrar):
        t0 = time.perf_counter()
        fonk()
        sureler.append(time.perf_counter() - t0)
    return statistics.mean(sureler), sureler


def calistir(df):
    """Sorguyu sonucunu toplamadan sonuna kadar çalıştırır ('noop' çıktı) — süre ölçümü için."""
    df.write.format("noop").mode("overwrite").save()


def dosya_ozeti(spark, yol, uzanti=None):
    """Bir dizindeki veri dosyalarının toplam boyutu (bayt) ve sayısı — Hadoop FileSystem API ile (S3 de olur).
    Yolunda '_' ya da '.' ile başlayan bir parça olanlar sayılmaz: _SUCCESS, _delta_log/, _temporary/ …"""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return 0, 0
    kok = p.toString().rstrip("/")
    it = fs.listFiles(p, True)
    toplam = adet = 0
    while it.hasNext():
        st = it.next()
        tam = st.getPath().toString()
        ad = st.getPath().getName()
        if any(parca.startswith(("_", ".")) for parca in tam[len(kok):].split("/") if parca):
            continue
        if uzanti and not ad.endswith(uzanti):
            continue
        toplam += st.getLen()
        adet += 1
    return toplam, adet


def mb(bayt):
    return round(bayt / 1024 / 1024, 2)


def explain_kaydet(df, dosya_adi):
    """explain(mode='formatted') çıktısını kanit/<dosya_adi> olarak kaydeder (Adım 8)."""
    import contextlib
    import io
    tampon = io.StringIO()
    with contextlib.redirect_stdout(tampon):
        df.explain(mode="formatted")
    metin = tampon.getvalue()
    os.makedirs(KANIT, exist_ok=True)
    with open(os.path.join(KANIT, dosya_adi), "w", encoding="utf-8") as f:
        f.write(metin)
    print(f"  📝 explain çıktısı → kanit/{dosya_adi}")
    return metin


def kucuk_csv(df, dosya_adi):
    """Küçük bir sonucu (birkaç yüz satır) analiz/veri/<dosya_adi> olarak CSV'ye yazar — grafikler için."""
    os.makedirs(ANALIZ_VERI, exist_ok=True)
    satirlar = df.collect()
    yol = os.path.join(ANALIZ_VERI, dosya_adi)
    with open(yol, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        for r in satirlar:
            w.writerow([r[c] for c in df.columns])
    print(f"  📊 {len(satirlar)} satır → analiz/veri/{dosya_adi}")
