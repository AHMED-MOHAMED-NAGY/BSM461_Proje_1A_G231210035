# Mimari İlk Taslak (Z0 — Aşama 1)

**Grup kodu:** `G231210035` · **Şablon:** Şablon 1 (Web Sunucu Log Analizi) · **Tarih:** 2 Aralık 2026

> Bu dosya Aşama 1 ilk taslağıdır. Henüz ölçülmeyen ya da ileri aşamalarda netleşecek alanlar `?` ile bırakılmıştır; Aşama 2–5 boyunca ölçümlerle tamamlanacaktır.

---

## 1. Omurga Mimarisi (Bileşen + Sürüm)

```
[Olay kaynağı]──▶[Toplama]──▶[Günlük/Kuyruk]──▶[Akış işleme]──▶[Servis deposu]──▶[Sunum]
      │                                   │                  │
      └──────────────▶[Ham depolama]──────┴──▶[Toplu işleme]─┘
```

| Kutu | Bileşen + Sürüm (`kanit/surumler.txt`) |
|---|---|
| Olay kaynağı | Kit üreticisi (`araclar/uretici.py`, Python 3.12 / `bsm461-araclar:2`) |
| Toplama | `confluent-kafka 2.6.1` üreticisi (`acks=all`, `enable.idempotence=true`) |
| Günlük/Kuyruk | Apache Kafka `4.0.0` (KRaft, tek düğüm, konu: `web-loglari`) |
| Akış işleme | Apache Spark `3.5.3` Structured Streaming + Delta Lake `3.2.1` |
| Ham depolama | SeaweedFS `4.48` (S3 uyumlu: `s3://ham/`, `s3://islenmis/`, `s3://tablolar/`) |
| Toplu işleme | Apache Spark `3.5.3` + Delta Lake `3.2.1` |
| Servis deposu | MongoDB `7.0` (`7.0.48`) + Elasticsearch `8.15.3` |
| Sunum | Kibana `8.15.3` + analiz grafikleri (`matplotlib 3.9.2`) |

---

## 2. Garanti Tablosu (İlk Taslak)

> **Tek bilgisayar (kit) sadeleştirmeleri:** Tek Kafka düğümü (`replication_factor=1`, `min.insync.replicas=1`), tek SeaweedFS düğümü (`replicaPlacement=000`, tek kopya), tek MongoDB ve tek Elasticsearch düğümü; TLS/kimlik doğrulama kapalı (yerel geliştirme ortamı). Gerçek üretimde bu katmanların tamamı çoklu düğüm ve çoğaltma (ör. RF=3) ile çalıştırılır.

| Ok (Geçiş) | ① Kaç kopya? | ② Sıra garantisi var mı? | ③ Ağ bölünürse / bileşen durursa ne olur? |
|---|---|---|---|
| Olay kaynağı → Toplama → Kafka (`web-loglari`) | Kitte **1 kopya** (tek Kafka broker); üretimde RF=3 | Aynı anahtar (`ip`) aynı bölüme gider → **bölüm içinde sıra var**, bölümler arası yok | Kafka durursa üretici yeniden dener / zaman aşımına düşer; tek broker olduğu için yazma durur (Z11'de denenecek) |
| Kafka → Akış işleme (Spark Structured Streaming) | Kafka'da 1 kopya; checkpoint S3'te (`s3://...`, kitte 1 kopya) | Bölüm içi okuma sırası korunur; olay zamanı sırası geç veriden bozulur (**watermark** ile yönetilir — Aşama 3'te kesinleşecek) | Spark yeniden başlarsa checkpoint'ten devam eder; at-least-once / idempotent yazma garantisi Aşama 3'te ölçülecek (`?`) |
| Olay kaynağı → Ham depolama (S3 / SeaweedFS) | Kitte **1 kopya** (`replicaPlacement=000`) | Tarih dizini (`tarih=YYYY-AA-GG/parca-*.jsonl`) bazlı; satır içi katı sıra garantisi yok | S3 erişilemezse toplu yazma başarısız olur, kısmi dosya riski doğar |
| Ham depolama → Toplu işleme (Spark + Delta Lake) | Kitte **1 kopya** (SeaweedFS) | Toplu işlem tarih/olay zamanına göre sıralar; Delta `_delta_log` atomik işlem sırası sağlar | Yarıda kesilmede Delta atomik kalır, çıplak Parquet kısmi kalabilir (Aşama 2'de `delta_deney.py` ile ölçülecek) |
| Toplu / Akış → Servis deposu (MongoDB & Elasticsearch) | Kitte **1 kopya** (tek düğüm) | MongoDB `_id` üzerinden `ReplaceOne(upsert)` (idempotent); ES belge indeksleme (`?`) | Servis deposu kesilirse yazma başarısız olur; yeniden çalıştırmada upsert ile tutarlılık korunur (`?`) |
| Servis deposu → Sunum (Kibana) | Okuma yolu (durumsuz) | Sorgu zamanında sıralama (`olay_zamani` / metrik) | Elasticsearch kapalıysa Kibana veri gösteremez |

---

## 3. Ekip Onayı

- [ ] Selim Altın
- [ ] Ahmed Mohamed Nagy Abouattia
- [ ] Abdullah Sait Avcı

*(Onay ekran görüntüsü `kanit/` içine eklenecektir.)*
