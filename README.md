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
4. Toplu hat grubun kararlarına göre değişti: `is/toplu_log.py` — T1'e haftanın günü, T2'ye en üst %1 IP payı, A1 eşiği için 5 dakikalık pencere ölçümü, `--ui-bekle`; varsayılanlar `--join broadcast` ve `--kodek zstd`. `is/bicim_deneyi.py` — `--sira` (kodek deneme sırası). `analiz/grafikler.py` — Şekil 1b (haftanın günü) ve Şekil 5 (IP payı).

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
# Ham veri: 14 günlük, 3 milyon olay (aynı grup kodu her seferinde aynı veriyi üretir)
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --toplu 3000000 --gun 14

# Kitin iskelet işi (Adım 6.2, bir kez). DİKKAT: ham IP'yi işlenmiş katmana ve Delta'ya yazar.
# Delta geçmişinde ham IP'li sürüm kalmasın diye toplu_log.py'den önce s3://tablolar/log/ silinmelidir
# (raporda Bölüm 5.3); toplu_log.py işlenmiş katmanın üzerine zaten KVKK'lı hâlini yazar.
docker compose exec spark spark-submit is/toplu_is.py --sablon log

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
docker compose exec araclar python araclar/mongo_log.py --sinir-ms <kartın p99 sınırı>   # Z6
docker compose exec araclar python araclar/es_log.py                                      # Z9
# Kibana: http://localhost:5601 → Data View "web-loglari", zaman alanı olay_zamani
```

## 4. Akış hattı

```bash
# Konu tasarımı (Z8): <N> bölüm — gerekçesi raporun 8. bölümünde
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic web-loglari
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic web-loglari --partitions <N>

# Terminal 1 — önce akış işi ("▶ başladı" yazınca üreticiyi başlatın)
docker compose exec spark spark-submit is/akis_log.py --cikti delta --watermark "<süre>" --esik <eşik>
# Terminal 2
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz 50
```

Deneyler (her deneyin `--deney` adı ayrıdır):

```bash
# Watermark deneyi — aynı süre, iki geç veri oranı
docker compose exec spark spark-submit is/akis_log.py --deney kart --sure 480
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz 50 --sure 300
docker compose exec spark spark-submit is/akis_log.py --deney gec30 --sure 480 --aciklama gec-orani=0.3
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz 50 --sure 300 --gec-orani 0.3

# Yeniden başlatma deneyi — çalışırken Ctrl+C, aynı komutla yeniden başlatın, sonra kontrol edin
docker compose exec spark spark-submit is/akis_log.py --cikti delta --deney yb
docker compose exec spark spark-submit is/akis_kontrol.py --deney yb --gonderilen <üreticinin yazdığı toplam>
```

## 5. Kırılma deneyleri (Z11)

```bash
docker compose stop kafka      # akış işi ve üretici ne yapıyor? → kanit/kirilma-deneyi-*.txt
docker compose start kafka
docker compose exec araclar python araclar/uretici.py --grup G231210035 --sablon log --hiz <tepe hız>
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
| `kirilma-deneyi.*` | Z11 deneylerinin günlükleri ve ekran görüntüleri |

## 7. Temizlik

```bash
docker compose --profile arama --profile pano --profile servis down -v   # BÜTÜN veriyi siler
```
