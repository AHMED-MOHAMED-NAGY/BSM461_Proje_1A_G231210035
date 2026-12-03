# Fiziksel plan yorumları (Z5 · Adım 8.2)

Planlar aşağıdan yukarı okunur. Veri: 3 000 000 olay, 14 gün. Makine: i7-13650HX, Docker'a 8 GB.

## explain-1 — zenginleştirme + `ip_bilgisi` join

Dosyalar: `explain-1-zenginlestirme-sortmerge.txt` (ÖNCE, broadcast kapalı) ·
`explain-1-zenginlestirme-broadcast.txt` (SONRA, grubun seçimi) · `explain-1-zenginlestirme-otomatik.txt`
(Spark'a bırakınca: 43 KB'lık tablo 10 MB'lık otomatik sınırın altında olduğu için Spark da broadcast seçti).

**Her iki planda ortak olan:**

- **Scan json (3)** — ham JSON elle verilen şemayla okunuyor. `PushedFilters: []`: JSON okuyucusu filtreyi
  aşağı itemez, her satırı baştan sona ayrıştırır.
- **Exchange (5) / (9)** `hashpartitioning(ip, bayt, tarih, olay_zamani, yontem, sure_ms, durum, ajan, yol, 8)` —
  `dropDuplicates()` yüzünden var. Log olaylarının kimliği yok, bu yüzden tekrarı bulmak için bütün alanlar
  birlikte anahtar: aynı satırın kopyaları aynı makinede buluşmalı. Öncesindeki **HashAggregate (4)** her
  makinede kendi payının tekrarlarını önceden ayıklıyor (combiner). ShuffleQueryStage istatistiği: 462.1 MiB,
  2.99 milyon satır — planın en pahalı adımı. Spark UI'da bu aşama (Stage 6) 21 görevle 1.4 dk toplam süre,
  471.7 MiB bellek taşması (spill) gösteriyor (`spark-ui-broadcast-gorev-dagilimi.png`). Görev süreleri dengeli:
  ortanca 5 s, en büyük 5 s (çarpıklık yok, çünkü anahtar bütün alanların birleşimi).
- **InMemoryRelation (2) / InMemoryTableScan (1)** — tekilleştirilmiş tablo diske önbelleğe alındı
  (`persist(DISK_ONLY)`), çünkü karantina, zenginleştirme ve 3 süre ölçümü aynı sonucu tekrar kullanıyor.
- **Filter (12)** — kritik alanlar (`olay_zamani, ip, yol, durum, sure_ms`) boş olmayanlar; boş olanlar
  karantinaya ayrı yazıldı.

**Fark — join düğümü:**

| | ÖNCE: `SortMergeJoin` | SONRA: `BroadcastHashJoin BuildRight` |
| --- | --- | --- |
| Büyük taraf (olaylar) | **Exchange (15)** + Sort (16): 2.99 milyon satır `ip`'ye göre ağda yeniden dağıtılıyor ve sıralanıyor | Exchange yok — olaylar oldukları yerde kalıyor |
| Küçük taraf (`ip_bilgisi`, 2 000 satır, 43 KB) | Exchange (19) + Sort (20) | **BroadcastExchange (17)**: tablo bir kez her makineye kopyalanıyor |
| Join süresi (3 tekrar ortalaması) | **4.74 s** (6.50 · 3.94 · 3.76) | **2.31 s** (2.67 · 2.06 · 2.19) |

Broadcast join büyük taraftaki Exchange'i (ve Sort'u) kaldırdığı için süre yarıya indi (4.74 → 2.31 s, %51).
`ip` çarpık bir anahtar (tek IP trafiğin %23.3'ü): sort-merge'de bu IP'nin bütün satırları tek göreve düşer;
broadcast'ta bu risk de ortadan kalkar.

## explain-2 — T2 sorgusu: en çok 5xx üreten yollar

Dosya: `explain-2-hata-yollari.txt` (Delta tablosu üzerinde).

- **Scan parquet (1)** — `PushedFilters: [IsNotNull(durum), GreaterThanOrEqual(durum,500)]`: `durum >= 500`
  filtresi Parquet okuyucusuna itildi; satır grubu istatistiklerinde (min/max) 500'ün altında kalan bloklar hiç
  okunmaz. `ReadSchema: struct<durum:int,yol_kalip:string>`: tablonun bütün sütunlarından yalnızca 2'si
  okunuyor (sütun budama). JSON'da ikisi de olmazdı.
- **Filter (2) / Project (3)** — itilen filtre Spark tarafında yine de uygulanır (blok içindeki satırlar için);
  sonra yalnızca `yol_kalip` kalır.
- **HashAggregate (4)** — `partial_count`: her makine kendi payını önceden sayar.
- **Exchange (5)** `hashpartitioning(yol_kalip, 8)` — `groupBy("yol_kalip")` yüzünden: aynı yolun ara sayıları
  aynı makinede toplanmalı. Ön sayım sayesinde ağdan satırlar değil, en fazla 13 yol × 8 bölüm ara sayı geçer.
- **HashAggregate (6)** — her yolun son sayısı.
- **Exchange (7)** `rangepartitioning(hata_5xx DESC, 8)` — `orderBy` yüzünden: bütün sonucu sıralamak için
  değerler aralıklara bölünür. **Sort (8)** — sonucu sıralar.
