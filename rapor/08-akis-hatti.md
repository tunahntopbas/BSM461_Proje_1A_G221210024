# 8. Akış hattı (Z8)

Kod: `is/akis_iskelet.py` (kitin iskeleti bizim iki sorumuza göre dolduruldu). Çalıştırma:
`docker compose --profile servis-ts up -d`, ardından `docker compose exec spark spark-submit is/akis_iskelet.py`.
Bütün sayılar `kanit/olcumler.csv` ve `kanit/akis-*.txt` dosyalarında. Ölçüm ortamı: Apple M1, Docker'a 4,786 GiB, Spark 3.5.3 `local[*]` (8 çekirdek).

## 8.1 Konu tasarımı

| Karar | Değer | Gerekçe |
|---|---|---|
| Konu | `sensorler` | Kitin varsayılanı. |
| Bölüm sayısı | 8 | Aşağıda. |
| Anahtar | `sensor_id` | Bir sensörün olayları hep aynı bölüme gidiyor. |
| Kopya | 1 (kit) / 3 (üretimde) | Bölüm 6.4. |
| Saklama | 7 gün (`retention.ms=604800000`) | Akış işi çökse bile bir hafta içinde kaldığı yerden devam edebilir. Bir haftadan eski olaylar siliniyor: bizde olayları Kafka'dan S3'e arşivleyen bir bileşen yok (Tablo 3.3). |

Bölüm sayısının hesabı:
- Hacim belirlemiyor. Kartın tepe yükü 570 KB/s (bölüm 4); tek düğümlü Kafka'mız üretici deneyinde en az 18.000 olay/s aldı, tepe yükün 4,5 katı (`kanit/akis-uretici-ayarlari.txt`).
- Tüketici paralelliği belirliyor. Spark her Kafka bölümünü bir görevle okuyor ve makinede 8 çekirdek var. 3 bölümde (kit varsayılanı) 5 çekirdek boş kalırdı; 8'den fazlası bu makinede paralellik kazandırmaz. 200 sensör 8 bölüme dengeli dağılıyor (en dolu ÷ ortalama = 1,063, bölüm 6.3).
- Büyüme: 100x'te tüketici sayısı artmalı, bölüm sayısı da onun katı olacak şekilde (ör. 32 ya da 64) yükseltilmeli. Bölüm sayısı sonradan artırılabiliyor ama anahtarların dağılımı değişiyor ve geçiş anında bir sensörün olayları arasında sıra garantisi kalmıyor. Bu yüzden büyüme bekleniyorsa baştan geniş tutulmalı. Ayrıntılı hesap Ek D.5'te.
- Uygulama: üretici konuyu ilk mesajda 3 bölümle açmıştı; silinip 8 bölümle yeniden oluşturuldu (`kanit/akis-konu.txt`).

Sıra garantisi: Kafka sırayı yalnızca bölüm içinde garanti ediyor. Anahtar `sensor_id` olduğu için tek bir sensörün olayları üretildiği sırayla okunuyor. Farklı sensörler arasında sıra yok ve sorularımız bunu gerektirmiyor. Asıl sıra sorunu Kafka'dan değil, olayların %5'inin 2 dakikaya kadar geç gelmesinden kaynaklanıyor. Bu yüzden pencereleri varış sırasına göre değil, olay zamanına (`olay_zamani`) göre kuruyoruz.

## 8.2 Üretici ayarları: `acks=all` ve idempotent üretici

- `acks=all`: Lider, mesajı bütün güncel kopyalar (ISR) yazdıktan sonra onaylıyor. Kopyası olmayan bir bölümde lider düşerse onaylanmış veri kaybolmuyor. Bedeli şu: her yazmada en yavaş kopyayı beklemek.
- İdempotent üretici: Her mesaja üretici kimliği ve sıra numarası ekleniyor. Ağ hatasında yeniden gönderilen mesajı broker ikinci kez yazmıyor; bölüm içi sıra da korunuyor. Bu ayar yalnızca üreticinin kendi yeniden denemesinden doğan tekrarı önlüyor. Uygulamanın aynı olayı iki kez göndermesini (bizim verideki "tekrar" kusuru) önlemiyor.

Ölçüm (`kanit/akis-uretici-ayarlari.txt`): `--hiz 20000 --sure 5`, her ayar 3 koşu, ayrı ve 8 bölümlü konular.

Dört ayarın (`acks=all` + idempotent, `acks=1`, `acks=1` + `--idempotent-kapali`, `acks=0`) her birinde koşular 5,35–5,51 sn sürdü, her koşuda 97.762 olay gönderildi ve Kafka'da 3 koşu toplamı 293.871 mesaj vardı (tam tablo Ek D.3).

Sonuç: Tek düğümlü, tek kopyalı ve ağsız bu kurulumda ayarlar arasında ölçülebilir fark yok. `acks=all`'ın beklediği başka kopya yok. Ağ hatası da olmadığı için yeniden deneme yaşanmıyor. 3 × 97.762 = 293.286 ile 293.871 arasındaki 585 mesaj üreticinin bilerek gönderdiği tekrarlar (%0,2), dört ayarda da aynı sayıda. Bu deney, idempotent üreticinin uygulama düzeyindeki tekrarı önlemediğini gösteriyor. `acks=all`'ın gecikme bedeli ancak 3 kopyalı ve ağ üzerinden çalışan bir kümede ölçülebilir; bunu kendi ortamımızda ölçemedik. Kararımız `acks=all` ve idempotent üretici. Kartın kayıp sınırı %1. Kopya gelmeden onay vermek (`acks=1` ya da `0`), lider düştüğünde onaylanmış mesajı kaybettirebilir.

## 8.3 Akış işi: pencere, watermark, tekrar

```
Kafka (sensorler, 8 bölüm)
  → JSON ayrıştır, sensor_id ve olay_zamani boş olanları ele
  → withWatermark(olay_zamani, 2 dakika)
  → dropDuplicates(bütün alanlar)                 tekrar eden olay bir kez sayılır
  → groupBy(1 dakikalık sabit pencere, sensor_id)  olay, anomali (titreşim > 1,0), en yüksek titreşim,
                                                    ortalama sıcaklık, son olay zamanı, son varış zamanı
  → update modu, 10 sn'de bir tetik
  → foreachBatch: PostgreSQL/TimescaleDB'ye upsert (sensor_id, pencere_baslangic)
```

İki soru bu dakikalık özetten servis deposundaki iki görünümle cevaplanıyor (`servis/sema.sql`):
- Akış 1 (`anomali_son10dk`): Son 10 dakikanın pencerelerinde anomalisi olan sensörler. 10 dakikalık kayan pencereyi Spark'ta değil sorguda kuruyoruz. Spark'ta 1 dakika kaydırmalı 10 dakikalık pencere her olayı 10 pencerede tutardı, yani 10 kat durum. Dakikalık özeti toplamak aynı cevabı veriyor.
- Akış 2 (`susan_sensorler`): 60 saniyedir hiç olayı Kafka'ya ulaşmamış sensörler. Olay zamanı değil varış zamanı (`son_varis`, Kafka zaman damgası) kullanılıyor; yoksa geç gelen bir olay sensörü "susmuş" gösterebilirdi. Spark'ta "gelmeyen olay" için çıktı üretilemiyor (tetiklenecek bir şey yok), bu yüzden görünüm boyut tablosundaki 200 sensörden başlıyor ve soru depoda cevaplanıyor.

### Pencere türü ve boyutu

1 dakikalık sabit (tumbling) pencere. Daha kısa pencere (ör. 10 sn), sensör başına saniyede 0,25 olay gelen deney hızımızda (`--hiz 50`) çoğu pencereyi boş ya da tek olaylı bırakırdı. 1 dakika hem iki sorunun ihtiyacına yetiyor hem de panonun "dakika başına" grafiğiyle aynı birimde.

### Watermark: kartın üç koşulu çelişiyor

| Kart koşulu | Watermark'a etkisi |
|---|---|
| Uyarı en geç 30 sn'de çıkmalı | Pencere sonucu beklemeden yayımlanmalı → kısa watermark ya da update modu |
| Olayların %5'i en fazla 2 dk geç geliyor | Geç olayın sayılması için pencere en az 2 dk açık kalmalı → watermark ≥ 2 dk |
| Sayıma girmeyen olay en fazla %1 | 30 sn'lik watermark %5'in büyük kısmını atar → sınır aşılır (ölçüm aşağıda) |

Seçimimiz: 2 dakikalık watermark ve update modu birlikte [4]. Update modu, pencere kapanmayı beklemeden her tetikte o ana kadarki sayıyı yazıyor. Yani anomali ilk göründüğü tetikte veritabanına gidiyor. Geç gelen olay da pencere 2 dk boyunca açık kaldığı için sonradan sayıma ekleniyor ve aynı satır upsert ile güncelleniyor. Bunun bedeli iki tane:
- Bir pencerenin sayısı 2 dakika boyunca kesin değil. Pano son dakikaları önce eksik gösterip sonra düzeltiyor. "Kesinleşmiş sayı" isteyen bir okuyucu (ör. S3'e append ile yazılan çıktı) sonucu ancak 2 dk + tetik süresi sonra görüyor.
- Durum (state) 2 dakikalık pencereyi ve tekrar ayıklama anahtarlarını tutuyor. Yani watermark ne kadar uzunsa bellek de o kadar çok.

Ödün verdiğimiz şey kesinleşme süresi: uyarı hızlı, sayının kesinleşmesi yavaş. Kayıp sınırından ödün vermiyoruz.

### 2 dk watermark ile 30 sn uyarı nasıl bir arada?

Watermark, sonucun **ne zaman yazıldığını** belirlemiyor. Yalnızca bir pencerenin durumunun ne zaman silineceğini ve hangi olayın "çok geç" sayılıp atılacağını belirliyor. Update modunda Spark her tetikte, o yığında değişen bütün pencereleri o ana kadarki sayılarla yazıyor. Pencerenin kapanmasını (watermark'ın geçmesini) beklemiyor. Bu yüzden 1,0'ı aşan bir titreşim, Kafka'ya vardığı tetikte işleniyor. Aynı yığının sonunda `sensor_dakika` satırı `anomali_sayisi > 0` olarak veritabanında. Pano görünümü (`anomali_son10dk`) bu satırı bir sonraki yenilemede gösteriyor. 2 dakika ise yalnızca o pencereye geç gelen olayların hâlâ eklenebildiği süre.

Append modunu seçseydik durum tersine dönerdi. Pencere ancak watermark geçince (pencere sonu + 2 dk) yazılırdı. Uyarı en erken 3 dk sonra çıkardı. S3'e yazılan "kesinleşmiş" çıktı bu yüzden append, uyarının kaynağı olan veritabanı ise update.

### Uyarı gecikmesi ölçümü

Olayın Kafka'ya varışından veritabanında okunabilir olduğu ana kadar geçen süreyi `batch_gunlugu` tablosundan ölçtük (yöntem ve altı koşunun tam tablosu Ek D.1, Tablo D.1). Checkpoint S3'teyken (SeaweedFS) en kötü gecikme saniyede 50 olayda 29,9 sn, 2000 olayda 37,5 sn çıktı; yani 30 sn sınırı yükte aşılıyordu. Tetiği 5 sn'ye indirmek bir şey değiştirmedi, çünkü yığın süresi zaten 10 sn'nin üstündeydi. Spark'ın ilerleme raporu nedeni gösterdi: durum güncellemesi ~0,3 sn, ama durumun checkpoint'e yazılması (`commitTimeMs`) 9–24 sn sürüyordu. Checkpoint makinenin diskine alınınca `commitTimeMs` 0,4–0,5 sn'ye, yığın süresi 2 sn'ye, en kötü gecikme 13,4 sn'ye indi (saniyede 8000 olayda 16,1 sn).

**Karar:** Akış işinin checkpoint'i yerel diskte (`is/akis_iskelet.py` varsayılanı). Bedeli: checkpoint tek makinenin diskine bağlı. Disk giderse iş baştan başlar (Kafka'da 7 gün saklama var, yeniden işlenebilir; upsert sayesinde sonuç bozulmaz). Gerçek bir kümede bunun karşılığı, sürücünün kalıcı diski ya da HDFS olurdu. Yerel checkpoint ile çökme deneyi tekrarlandı (bölüm 8.5).

## 8.4 Geç veri deneyi

`analiz/gec_veri_deneyi.sh`: üretici `--hiz 50 --sure 300`. Akış işi aynı konuyu iki ayrı sorguyla, 2 dk ve 30 sn watermark ile işledi. Gerçek değer, konudaki bütün mesajların toplu okunup aynı kuralla ayıklanmasıyla hesaplandı (`analiz/akis_dogrula.py`).

| Geç oranı | Üreticinin "gönderilen"i | Kafka'daki mesaj | Tekrar | sensor_id ya da zaman boş | Tekrarsız geçerli olay | 5 sn'den geç varan | 2 dk watermark: sayıma girmeyen | 30 sn watermark: sayıma girmeyen |
|---|---|---|---|---|---|---|---|---|
| %5 (kart) | 14.673 | 14.702 | 29 | 9 | 14.664 | 763 | 0 (%0) | 606 (%4,13) |
| %30 | 14.634 | 14.660 | 26 | 5 | 14.629 | 4.395 | 0 (%0) | 3.374 (%23,06) |
| %50 | 14.533 | 14.562 | 29 | 9 | 14.524 | 7.223 | 0 (%0) | 5.618 (%38,68) |

(Kaynak: `kanit/akis-gec-kart-*.txt`, `akis-gec-30-*.txt`, `akis-gec-50-*.txt`.)

Sonuç: 2 dakikalık watermark üç oranda da hiçbir olayı kaçırmadı, çünkü üretici geç olayları en fazla 2 dakika geciktiriyor. 30 saniyelik watermark ise kartın oranında bile olayların %4,13'ünü sayım dışı bıraktı; bu, %1 sınırının 4 katı. Spark'ın "watermark nedeniyle atılan satır" sayacı da aynı sonucu veriyor. Sayıların nasıl okunduğu (tekrarlar, sayaç farkı) Ek D.4'te. Gecikme kartın sınırını (2 dk) aşarsa ne olduğu bölüm 11'de.

## 8.5 Yeniden başlatma deneyi ve teslim garantisi

Deney 1 ve 2 ile geç veri deneyi, checkpoint henüz S3'teyken yapıldı. Checkpoint yerel diske alındıktan sonra deney 2 tekrarlandı (deney 3).

Üç deney yapıldı. Ayrıntılar, komutlar ve deney başına tablolar Ek D.2'de.

| Deney | Ne yapıldı | Sonuç |
|---|---|---|
| 1. Yığınlar arasında öldürme (`analiz/yeniden_baslatma_deneyi.sh`) | Üretici `--hiz 50 --sure 360` çalışırken iş `kill -9` ile öldürüldü, 60 sn sonra aynı checkpoint ile başlatıldı. Çıktı hem veritabanına hem S3'e (append) | 17.513 olayın hepsi tabloda (kayıp 0), 1.393 pencerenin hepsi doğru, iki kez yazılan yığın 0; S3'te 796 pencere, tekrar 0 |
| 2. Veritabanına yazdıktan sonra, ofset kaydedilmeden çökme (`analiz/cokme_deneyi.sh`, `--cokme-batch 8`) | 8. yığın commit edildikten hemen sonra süreç `os._exit(1)` ile kapandı, aynı checkpoint ile yeniden başlatıldı | Yığın 8 iki kez yazıldı (194 + 194 satır); 11.674 olayın hepsi tabloda, kayıp 0, fazla 0; 995 pencere doğru |
| 3. Deney 2, checkpoint yerel diskte | Aynı çökme, `--checkpoint file:///kit/veri/checkpoint` | Yığın 8 yine iki kez yazıldı (178 + 178); 11.665 olayın hepsi tabloda, 992 pencere doğru |

### Teslim garantisi

- **Kafka'dan okuma:** En az bir kez. Spark ofseti yığın bittikten sonra kaydediyor. Çökme olursa yarım kalan yığın baştan işleniyor (deney 2'de yığın 8).
- **Veritabanına yazma:** Upsert, `(sensor_id, pencere_baslangic)` anahtarıyla yapılıyor. Değer, pencerenin o ana kadarki toplam sayısı (artış değil). Aynı yığın ikinci kez yazılınca aynı satırlar aynı değerlerle yeniden yazılıyor. Sonuç tam bir kez yazılmış gibi (deney 2: yığın iki kez yazıldı, tablo yine doğru).
- **S3'e yazma (append):** Spark'ın dosya yazıcısı hangi yığının yazıldığını `_spark_metadata` günlüğünde tutuyor. Okuyan taraf yalnızca günlükteki dosyaları görüyor, bu yüzden tam bir kez.
- **Kartın "sayıma girmeyen ≤ %1" koşulu:** 2 dk watermark ile geç veri deneyinde 0, yeniden başlatmada 0, çökmede 0.

Bu garanti, iş yeniden başlatıldığı sürece geçerli. Kafka 60 sn'den uzun kapalı kalırsa akış işi ölüyor ve kendiliğinden geri gelmiyor (bölüm 11). Yeniden başlatılınca yine kayıpsız toparlanıyor.
