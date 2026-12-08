# BSM461_Proje_1A_G231210035 — Web Sunucu Log Analizi (Şablon 1)

Bir e-ticaret sitesinin web sunucu loglarını uçtan uca işleyen büyük veri hattı:
Kafka → Spark Structured Streaming (5xx alarmı, en yavaş yol) · S3 → Spark toplu iş → Parquet + Delta Lake →
MongoDB (servis deposu) · Elasticsearch + Kibana (arama ve pano).

> **Grup kodu:** `G231210035` · **Şube:** `1A` (Selim ve Abdullah: `2A`) · **Üyeler:** Selim Altın (`G231210558`), Ahmed Mohamed Nagy Abouattia (`G231210565`), Abdullah Sait Avcı (`G231210035`) · Senaryo kartı: `kanit/senaryo.txt`

---

## 0. Gereksinimler

- Docker Desktop (Windows'ta WSL 2), Docker'a en az **7 GB** bellek (Elasticsearch + Kibana açık).
  Windows: `%UserProfile%\.wslconfig` → `[wsl2]` altına `memory=8GB`, sonra `wsl --shutdown`.
- 20 GB boş disk. Komutların hepsi bu klasörde (docker-compose.yml'nin yanında) çalıştırılır.

**Kitten farkımız:**
1. `araclar/Dockerfile`'a grafikler için `matplotlib==3.9.2` eklendi (`pip install` satırına). İmajı yeniden kurmak için: `docker compose build araclar`.
2. `docker-compose.yml` içinde `s3` (SeaweedFS) sağlık kontrolü `http://localhost:9333/cluster/status` yerine `http://127.0.0.1:9333/cluster/status` olarak güncellendi. **Neden:** Windows WSL 2'de `networkingMode=mirrored` açıkken kapsayıcı içinde `localhost` önce IPv6 (`::1`) adresine çözümleniyor, SeaweedFS ise IPv4 dinlediği için sağlık kontrolü `Connection refused` veriyordu. `127.0.0.1` bütün ortamlarda çalışır.
3. KVKK gereği `KVKK_TUZ` sabit değeri koddan (`is/ortak_log.py`) kaldırıldı; `.env` dosyasından (`docker-compose.yml` → `spark` servisi) okunur. Açık depoda yalnızca `.env.example` yer alır.
4. Toplu hat grubun kararlarına göre değişti: `is/toplu_log.py` — T1'e haftanın günü, T2'ye en üst %1 IP payı, A1 eşiği için 5 dakikalık pencere ölçümü, `--ui-bekle`; varsayılanlar `--join broadcast` ve `--kodek zstd`. `is/bicim_deneyi.py` — `--sira` (kodek deneme sırası). `analiz/grafikler.py` — haftanın günü grafiği ve IP payı grafiği; grafik numaraları rapordaki şekil numaralarıyla aynı (Şekil 3–8).
5. Akış hattı (Aşama 3): `docker-compose.yml`'de `spark` servisine `spark-checkpoint:/checkpoint` birimi eklendi (akış checkpoint'i yerel diskte — S3'te her yığın 13–23 s sürdü; ilk kez `docker compose up -d` gerekir). `is/akis_log.py` — eşik %20, tetik 2 s, A1'de ayrı uyarı yolu (`a1_alarm` → Kafka `alarmlar`) ve kayıt yolu (`a1_5xx` → Delta, `--kayit-tetik 10 s`), olgun pencere şartı, göreli tepe bayrağı (`--normal-hiz`, `--tepe-carpani`), `--checkpoint`, `--durum-bolum`, yığın süresi / uyarı gecikmesi ölçümleri; A2'de anlık yol (`a2_anlik` → Kafka `yavas_yollar`, update) ve kesin yol (Delta, append, 10 s, `yazilma` sütunu). `is/akis_kontrol.py` — kesin A2 cevabının gecikmesi. Yeni: `is/kafka_bolum_deneyi.py`.
6. Servis deposu (Aşama 4): `araclar/mongo_log.py` — üçüncü erişim deseni (E3), referans modeliyle karşılaştırma, indeksli ↔ indekssiz ölçüm (incelenen belge sayısıyla), iki kez yükleme kanıtı, `--olcek-gun`. `araclar/es_log.py` — `yol.standart` karşılaştırma alanı, üç yol yöntemi, `dynamic: strict` + ham IP sınaması, yenileme açık ↔ kapalı (`--karsilastir`), Parquet'e göre boyut. Yeni: `araclar/kibana_pano.py`.
7. Mimari (Aşama 5): `analiz/mimari_sema.py` → `kanit/mimari.png` (Z0 şeması). Grafikler ve şema `analiz/` ve `kanit/` altında depoda.

## 1. Ortamı kurun ve doğrulayın

```bash
cp .env.example .env    # ardından .env içindeki KVKK_TUZ değerini kendi gizli tuzunuzla değiştirin
docker compose build araclar
docker compose --profile arama --profile pano --profile servis up -d
docker compose exec araclar python araclar/dogrula.py          # (Git Bash / WSL'de: ./dogrula.sh --tam)
docker compose exec spark spark-submit is/dogrula_spark.py
docker compose exec -T araclar python araclar/senaryo.py --grup G231210035 --sablon log > kanit/senaryo.txt
```

Windows PowerShell'de son satır yerine şunu kullanın (PowerShell'in `>` işareti dosyayı UTF-16 yazar, Türkçe harfler bozulur):

```powershell
docker compose exec -T araclar python araclar/senaryo.py --grup G231210035 --sablon log | Out-File -Encoding utf8 kanit/senaryo.txt
```

## 2. Toplu hat

```bash
# Ham veri: 14 günlük, 3 milyon olay (aynı grup kodu aynı dağılımı üretir). Not: üretici "son 14 günü" BUGÜNÜN tarihine
# göre üretir; raporun ölçümleri 3 Aralık 2026'da alındı — başka bir günde sayılar binde birkaç farklı çıkar (kanit/sifirdan-deneme.txt).
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --toplu 3000000 --gun 14

# Kitin iskelet işi (Adım 6.2, bir kez). DİKKAT: ham IP'yi işlenmiş katmana ve Delta'ya yazar.
# Delta geçmişinde ham IP'li sürüm kalmasın diye hemen ardından s3://tablolar/log/ silinir (raporda Bölüm 5.3);
# toplu_log.py işlenmiş katmanın üzerine zaten KVKK'lı hâlini yazar.
docker compose exec spark spark-submit is/toplu_is.py --sablon log
docker compose exec araclar python -c "import sys; sys.path.insert(0, 'araclar'); from ortak import s3; c = s3(); [c.delete_object(Bucket='tablolar', Key=o['Key']) for p in c.get_paginator('list_objects_v2').paginate(Bucket='tablolar', Prefix='log/') for o in p.get('Contents', [])]; print('s3://tablolar/log/ silindi')"

# Temizleme → join → KVKK → Parquet → Delta → iki toplu soru → explain → çarpıklık → A1 eşiği
# Varsayılanlar grubun kararlarıdır: --join broadcast (Z5), --kodek zstd (Z2), tarih başına tek dosya (Z4)
docker compose exec spark spark-submit is/toplu_log.py

# Deneyler (sonuçlar kanit/olcumler.csv'ye eklenir)
docker compose exec spark spark-submit is/toplu_log.py --join sortmerge --ui-bekle 60   # Z5: önce (UI 60 s açık kalır)
docker compose exec spark spark-submit is/toplu_log.py --join broadcast --ui-bekle 90   # Z5: sonra
docker compose exec spark spark-submit is/toplu_log.py --birlestirme-yok      # Z4: küçük dosya problemi
docker compose exec spark spark-submit is/toplu_log.py                         # son hâl (varsayılan ayarlar)
docker compose exec spark spark-submit is/bicim_deneyi.py                      # Z2: JSON ↔ Parquet, 3 kodek
docker compose exec spark spark-submit is/bicim_deneyi.py --sira gzip,zstd,snappy --tekrar 5   # ters sıra (JVM ısınması)

# Tablo biçimi (Z7) — son hâl toplu_log.py'den SONRA
docker compose exec spark spark-submit is/delta_deney.py ikinci-yazma
docker compose exec spark spark-submit is/delta_deney.py gecmis
docker compose exec spark spark-submit is/delta_deney.py hazirla
docker compose exec spark spark-submit is/delta_deney.py kes-delta             # "YAZMA BAŞLADI" → ~10 s sonra Ctrl+C
docker compose exec spark spark-submit is/delta_deney.py kes-parquet           # "YAZMA BAŞLADI" → ~10 s sonra Ctrl+C
docker compose exec spark spark-submit is/delta_deney.py kontrol
# Not: 3 s'de kesince ikisi de sağlam kaldı (yazma eski dosyaları silme noktasına gelmemişti); ~10 s'de kesin.

# Grafikler (Z10)
docker compose exec araclar python analiz/grafikler.py
```

## 3. Servis deposu ve arama

```bash
docker compose exec araclar python araclar/mongo_log.py --sinir-ms 50 --olcek-gun 1095   # Z6: p50/p99, gömme ↔ referans, indeks önce/sonra, 1095 günlük (sentetik) ölçek
docker compose exec araclar python araclar/es_log.py --karsilastir                        # Z9: son günü yükle (yenileme açık ↔ kapalı), 3 yol yöntemi, strict sınaması, sorgular
docker compose exec araclar python araclar/kibana_pano.py                                 # Z9: Data View + 4 Lens görseli + Dashboard (bsm461-pano)
# Kibana: http://localhost:5601/app/dashboards#/view/bsm461-pano  (ekran görüntüsü: kanit/kibana-pano.png)
```

## 4. Akış hattı

```bash
# Bölüm sayısı kararının ölçümleri (Z8, rapor 8.1)
docker compose exec spark spark-submit is/kafka_bolum_deneyi.py          # IP dağılımıyla 1–12 bölümde denge (hesap)
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic bolum-hiz-testi --partitions 1
docker compose exec kafka /opt/kafka/bin/kafka-producer-perf-test.sh --topic bolum-hiz-testi --num-records 1000000 --record-size 180 --throughput -1 --producer-props bootstrap.servers=localhost:9092 acks=all linger.ms=20 compression.type=lz4
docker compose exec kafka /opt/kafka/bin/kafka-producer-perf-test.sh --topic bolum-hiz-testi --num-records 1000000 --record-size 180 --throughput -1 --producer-props bootstrap.servers=localhost:9092 acks=1 linger.ms=20 compression.type=lz4
docker compose exec kafka /opt/kafka/bin/kafka-consumer-perf-test.sh --bootstrap-server localhost:9092 --topic bolum-hiz-testi --messages 2000000 --timeout 60000
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic bolum-hiz-testi

# Konu tasarımı (Z8): 3 bölüm, 3 gün saklama, 1 saatlik segment — gerekçesi raporun 8.1 bölümünde.
# Üretici konu yoksa onu kendisi 3 bölümle ve varsayılan 7 günlük saklamayla açar; bu yüzden ÖNCE bizim ayarlarla açın
# (konu varsa önce --delete). Alarmlar ayrı konuya yazılır.
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic web-loglari --partitions 3 --replication-factor 1 --config retention.ms=259200000 --config segment.ms=3600000
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic alarmlar --partitions 1 --replication-factor 1 --config retention.ms=259200000
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic yavas_yollar --partitions 1 --replication-factor 1 --config retention.ms=259200000

# Terminal 1 — önce akış işi ("Checkpoint:" satırı görününce üreticiyi başlatın)
# Varsayılanlar grubun kararlarıdır: tetik 2 s, kayıt tetiği 10 s, eşik %20, checkpoint yerel disk, durum 3 bölüm
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney ilk_son
# Terminal 2
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz 50 --sure 400
# Çıktı kontrolü (gönderilen = üreticinin yazdığı "toplam N olay")
docker compose exec spark spark-submit is/akis_kontrol.py --deney ilk_son --gonderilen <N>
# Bölüm başına ileti (gerçek denge)
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic web-loglari

# Gecikme deneyi (rapor 8.2): checkpoint yeri ve durum bölüm sayısı — her biri ayrı --deney adıyla
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney g_s3_b8 --sure 220 --checkpoint s3 --durum-bolum 8
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney g_yerel_b8 --sure 220 --durum-bolum 8
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney g_yerel_b3 --sure 220
#   (her birinin yanında Terminal 2'de: uretici.py ... --hiz 50 --sure 180)
```

Deneyler (her deneyin `--deney` adı ayrıdır):

```bash
# Tepe yük (rapor 8.2): kitte normal × 4 ve kartın gerçek tepesi
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney tepe200 --sure 290
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz 200 --sure 240
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney kart1200 --sure 290 --normal-hiz 300
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz 1200 --sure 240

# Watermark deneyi (rapor 8.3) — aynı süre, iki geç veri oranı; ardından 1 dk'lık watermark'la aynısı
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney kart --sure 360
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz 50 --sure 300
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney gec30 --sure 360 --aciklama gec-orani=0.3
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz 50 --sure 300 --gec-orani 0.3
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney wm1 --sure 360 --watermark "1 minute"
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz 50 --sure 300
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney wm1_gec30 --sure 360 --watermark "1 minute"
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz 50 --sure 300 --gec-orani 0.3
#   her deneyden sonra: docker compose exec spark spark-submit is/akis_kontrol.py --deney <ad> --gonderilen 15000

# Yeniden başlatma deneyi (rapor 8.4) — üretici çalışırken işi öldürün, aynı komutla yeniden başlatın
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney yb                                   # Terminal 1
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz 50 --sure 420          # Terminal 2
docker compose exec spark sh -c "pkill -9 -f 'akis_log.py --cikti delta --deney yb'"                              # 150 s sonra: çökme
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney yb --sure 290                        # 15 s sonra: aynı komut
docker compose exec spark spark-submit is/akis_kontrol.py --deney yb --gonderilen <üreticinin yazdığı toplam>
```

## 5. Kırılma deneyleri (Z11, rapor Bölüm 11)

```bash
# Deneme 1 — akış işi ve üretici çalışırken Kafka 60 s durur (kanıt: kanit/kirilma-deneyi-kafka.txt)
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney kirilma_kafka --sure 420          # Terminal 1
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz 50 --sure 300     # Terminal 2
docker compose stop kafka                                                                                   # 90 s sonra
docker compose start kafka                                                                                  # 60 s sonra → akış işi düşer
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney kirilma_kafka --sure 150          # aynı komutla yeniden
docker compose exec spark spark-submit is/akis_kontrol.py --deney kirilma_kafka --gonderilen 15000

# Deneme 2 — toplu iş Parquet yazarken S3 60 s durur (kanıt: kanit/kirilma-deneyi-s3.txt); gerçek tablolar bozulmasın
# diye iş test klasörlerine yönlendirilir (önce bir kez tam çalıştırın, sonra aynı komutu tekrar çalıştırıp kesin)
docker compose exec -e LOG_PARQUET=s3a://islenmis/log_kirilma/ -e LOG_TABLO=s3a://tablolar/log_kirilma -e LOG_KARANTINA=s3a://islenmis/log_karantina_kirilma/ -e LOG_SONUC=s3a://islenmis/log_sonuc_kirilma/ -e KANIT=/tmp/kirilma_kanit -e ANALIZ_VERI=/tmp/kirilma_veri spark spark-submit is/toplu_log.py --tekrar 1
docker compose stop s3                                                                                      # "6. Parquet" satırı görününce
docker compose start s3                                                                                     # 60 s sonra
```

## 6. Kanıtlar (`kanit/`)

| Dosya | Ne |
|---|---|
| `ortam.png` | doğrulama çıktısı |
| `senaryo.txt` | senaryo kartı |
| `olcumler.csv` | bütün ölçümler — işler buraya kendiliğinden ekler |
| `explain-1-zenginlestirme-*.txt` · `explain-2-hata-yollari.txt` | fiziksel planlar |
| `explain-yorum.md` | planların düğüm düğüm yorumu (her Exchange neden orada, PushedFilters) |
| `spark-ui-*.png` | Spark UI: aşamalar, görev süresi dağılımı |
| `mimari.png` · `surumler.txt` | omurga şeması (Z0, `analiz/mimari_sema.py`) · bileşen sürümleri |
| `kibana-pano.png` | Kibana panosu (Z9, `araclar/kibana_pano.py`) |
| `kirilma-deneyi-kafka.txt` · `kirilma-deneyi-s3.txt` | Z11 deneylerinin zaman çizelgesi, günlükleri ve sonuçları |

## 7. Temizlik

```bash
docker compose --profile arama --profile pano --profile servis down -v   # BÜTÜN veriyi siler
```
