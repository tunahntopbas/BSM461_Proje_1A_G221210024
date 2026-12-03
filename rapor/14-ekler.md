# Ekler

## Ek A: Ortam kanıtı ve pano görüntüleri

![Ortam](../kanit/ortam.png)

**Şekil A.1.** Kitin doğrulama çıktısı (`./dogrula.sh --tam`), grubun bilgisayarında.

![Pano](../kanit/grafana-pano.png)

**Şekil A.2.** Grafana panosu, normal çalışma (üretici `--hiz 50`, bölüm 9.5).

![Pano, Kafka kapalı](../kanit/kirilma-deneyi-kafka-grafana.png)

**Şekil A.3.** Grafana panosu, Kafka durdurulduğunda (bölüm 11).

## Ek B: Veri sözlüğü

Kaynak: `araclar/uretici.py` (şablon `iot`, grup `G221210024`). Değer aralıkları 17.11.2026'da üretilen 200.000 satırlık toplu örnekten (2 gün, `--toplu 200000 --gun 2`) DuckDB ile ölçüldü (`kanit/olcumler.csv`). Kafka konusu: `sensorler`, mesaj anahtarı: `sensor_id`.

### Olay: `sensorler` konusu / `s3://ham/iot/tarih=YYYY-MM-DD/*.jsonl`

Her olay tek satırlık bir JSON nesnesi. Ortalama boyut 142,58 bayt (akış, 1934 mesaj), 142,57 bayt (toplu, 200.000 satır).

**Tablo B.1.** Olay alanları.

| Alan | Anlam | Tip | Birim | Örnek | Ölçülen aralık / not |
|---|---|---|---|---|---|
| `olay_zamani` | Ölçümün sensörde alındığı an (olay zamanı) | metin, ISO 8601, milisaniyeli, UTC (`Z`) | — | `2026-11-17T17:17:18.855Z` | Akışta olayların %4,81'i Kafka'ya yazılma anından 5 sn'den daha eski geldi, en büyük gecikme 118,7 sn. Pencereleme bu alana göre yapılacak. |
| `sensor_id` | Sensörün kimliği | metin | — | `sensor-066` | `sensor-001` … `sensor-200`, 200 farklı değer. Kafka anahtarı. 41 kayıtta null, 39 kayıtta alan hiç yok. |
| `bolge` | Sensörün bulunduğu coğrafi bölge | metin (7 değer) | — | `İç Anadolu` | Marmara, Ege, Akdeniz, İç Anadolu, Karadeniz, Doğu Anadolu, Güneydoğu. Üreticide bölge sensör numarasından türetiliyor (`sensör no % 7`), yani her sensörün bölgesi sabit. |
| `sicaklik` | Ölçülen sıcaklık | ondalıklı sayı (2 basamak) | °C | `18.86` | min 5,66 · ortanca 20,71 · ort 21,71 · %99 36,37 · max 73,38. Üretici kodunda bölgeye göre taban değer ve gün içinde ±4 °C'lik bir döngü var; bunu veride Toplu 1 sorusuyla göstereceğiz. 45 °C üstü 500 kayıt (anomali). |
| `nem` | Bağıl nem | ondalıklı sayı (1 basamak) | % (varsayım) | `53.0` | min 33,2 · ort 52,2 · max 73,2. Kit birimi yazmıyor; 0–100 aralığında kaldığı için bağıl nem yüzdesi kabul ettik. |
| `titresim` | Titreşim şiddeti | ondalıklı sayı (3 basamak) | belirtilmemiş (g kabul edilebilir) | `0.271` | min 0,001 · ort 0,210 · %99 0,324 · max 3,998. Normalde ~0,2 civarında; 1,0 üstü 782 kayıt (anomali). Kit birimi yazmıyor, raporda varsayım olarak belirtilecek. |

### Boyut tablosu: `s3://ham/boyut/iot/sensorler.csv`

200 satır, 6.421 bayt. Olaylarla `sensor_id` üzerinden join yapılır.

**Tablo B.2.** Boyut tablosu alanları.

| Alan | Anlam | Tip | Birim | Örnek | Not |
|---|---|---|---|---|---|
| `sensor_id` | Sensör kimliği (join anahtarı) | metin | — | `sensor-001` | 200 tekil değer, olaylardaki `sensor_id` ile aynı küme. |
| `bolge` | Sensörün bölgesi | metin | — | `Ege` | Bölge başına 28–29 sensör. Olaydaki `bolge` ile aynı olmalı; olayda null/eksik olduğunda buradan doldurulabilir. |
| `model` | Sensör modeli | metin (5 değer) | — | `SN-10` | SN-12 48, KM-5 45, SN-10 43, TX-100 40, TX-200 24 sensör. |
| `kurulum_yili` | Sensörün kurulduğu yıl | tam sayı | yıl | `2020` | 2018–2025. |

## Ek C: Kusur örnekleri (bölüm 10)

Kitin üreticisi veriye bilerek dört kusur ekliyor. Aşağıdaki örneklerin hepsi kendi grup kodumuzla (`G221210024`, şablon `iot`) 17.11.2026'da üretilen veriden alındı. Mesajlar değiştirilmeden alıntılandı. Sayılar `kanit/olcumler.csv` dosyasında.

Kullanılan veri:
- Akış: `olcum-bayt` konusuna `--hiz 100 --sure 20` ile gönderilen 1930 olay. Kafka'da 1934 mesaj oldu.
- Toplu: `--toplu 200000 --gun 2` ile S3'e yazılan 200.000 satır (`s3://ham/iot/tarih=2026-11-15/`, `tarih=2026-11-16/`).

### 1. Çarpık anahtar

Bizim şablonumuzda sensör düzeyinde çarpıklık zayıf. 200.000 satırda sensör başına ortalama 999,6 olay var; en çok gönderen `sensor-139` 1100 olayla ortalamanın 1,10 katı. En az gönderen `sensor-026` ise 664 olayla ortalamanın 0,66 katı. Yani sensörlerin bir kısmı az gönderiyor, ama tek bir sensör yükü domine etmiyor. Kitin README'si "birkaç anahtar olayların çoğunu üretir" diyor. Bu durum diğer şablonlarda (log, satış) belirgin; bizim verimizde sensör seçimi neredeyse eşit dağılıyor.

Çarpıklık bölüm düzeyinde ortaya çıkıyor. Yalnızca 200 farklı anahtar olduğu için anahtarlar bölümlere eşit dağılmıyor:
- Kafka'da 3 bölümlü `olcum-bayt` konusuna gelen 1934 mesaj bölümlere 743 / 637 / 554 dağıldı (en dolu / ortalama = 1,15).
- Aynı 200.000 satırı DuckDB'nin `hash(sensor_id) % 8` ifadesiyle 8 bölüme ayırınca en dolu bölümde 32.783, en boşta 17.972 satır çıktı (en dolu / ortalama = 1,31). DuckDB'nin hash fonksiyonu Kafka'nınkiyle (murmur2 [3]) aynı değil. Kafka'nın kendi bölümleyicisiyle ölçüm bölüm 6.1 ve 6.3'te: 8 bölümde oran 1,063.

En dolu bölüme düşen bir mesaj (Kafka bölüm 2):

```
sensor-049 | {"olay_zamani": "2026-11-17T17:42:42.249Z", "sensor_id": "sensor-049", "bolge": "Marmara", "sicaklik": 22.13, "nem": 54.0, "titresim": 0.261}
```

### 2. Geç olay

Akışta 1934 mesajın 93'ünde Kafka'ya yazılma zamanı (`CreateTime`) olay zamanından 5 saniyeden fazla sonraydı (%4,81; kartta %5). En büyük gecikme 118,7 saniye (kartta en fazla 2 dk). Örnek: aşağıdaki olay Kafka'ya `olay_zamani`'ndan 117,6 saniye sonra yazıldı.

```
{"olay_zamani": "2026-11-17T17:40:45.619Z", "sensor_id": "sensor-156", "bolge": "Akdeniz", "sicaklik": 30.21, "nem": 46.9, "titresim": 0.154}
```

Kısa okumada (`sensorler` konusu, 20 mesaj) da aynı durum görüldü: `2026-11-17T17:17:22` civarı mesajların arasında `olay_zamani` `17:15:45.001Z` ve `17:15:39.175Z` olan iki olay geldi.

### 3. Tekrar eden olay

Akışta üretici 1930 olay gönderdiğini yazdı, Kafka'da 1934 mesaj vardı. Aradaki 4 mesaj aynı olayın ikinci kopyası. Toplu veride 200.000 satırın 427'si birebir tekrar (%0,21). Üretici de "içinde 427 tekrar" yazdı, DuckDB ile `count(*) - count(DISTINCT satır)` aynı sonucu verdi. Örnek (toplu veride iki kez geçiyor):

```
{"olay_zamani": "2026-11-16T19:00:13.119Z", "sensor_id": "sensor-080", "bolge": "İç Anadolu", "sicaklik": 14.88, "nem": 65.7, "titresim": 0.166}
```

Akıştan bir örnek:

```
{"olay_zamani": "2026-11-17T17:42:46.280Z", "sensor_id": "sensor-069", "bolge": "Güneydoğu", "sicaklik": 33.47, "nem": 44.2, "titresim": 0.173}
```

### 4. Kirli kayıt

Toplu veride 182 kayıtta bir alan hiç yok, 195 kayıtta alan var ama değeri `null`. Toplam 377 kayıt, %0,19 (varsayılan oran %0,2).

**Tablo C.1.** Kirli kayıtların alanlara dağılımı (toplu, 200.000 satır).

| Alan | Eksik (alan yok) | Boş (`null`) |
|---|---|---|
| `sensor_id` | 39 | 41 |
| `bolge` | 29 | 38 |
| `sicaklik` | 40 | 42 |
| `nem` | 32 | 46 |
| `titresim` | 42 | 28 |

Eksik alan örneği (`sicaklik` yok):

```
{"olay_zamani": "2026-11-15T08:44:06.697Z", "sensor_id": "sensor-129", "bolge": "İç Anadolu", "nem": 57.7, "titresim": 0.292}
```

Boş değer örnekleri:

```
{"olay_zamani": "2026-11-15T08:53:17.228Z", "sensor_id": "sensor-139", "bolge": "Güneydoğu", "sicaklik": null, "nem": 43.9, "titresim": 0.232}
{"olay_zamani": "2026-11-15T10:36:34.032Z", "sensor_id": null, "bolge": "Güneydoğu", "sicaklik": 36.09, "nem": 48.7, "titresim": 0.226}
```

Akışta 1934 mesajda 1 kirli kayıt çıktı (`sicaklik: null`).

Not: Kusur sayılmayan ama ayırt edilmesi gereken bir durum daha var: gerçek anomaliler. Toplu veride titreşimi 1,0'ın üstünde 782 kayıt var (normal ortalama 0,21). Örnek:

```
{"olay_zamani": "2026-11-15T23:32:18.318Z", "sensor_id": "sensor-167", "bolge": "Güneydoğu", "sicaklik": 58.35, "nem": 46.4, "titresim": 3.123}
```

Bunlar temizlik sırasında atılmamalı, çünkü Akış 1 sorusunun aradığı şey tam olarak bu.

## Ek D: Akış hattı ölçümlerinin ayrıntısı (bölüm 8)

### D.1 Uyarı gecikmesi ölçümü

Ölçtüğümüz süre: olayın Kafka'ya varışından, veritabanında okunabilir olduğu ana (yığının commit'i) kadar. `batch_gunlugu` her yığın için commit zamanını (`yazilma`) ve yığına giren en geç varışı (`max_varis`) tutuyor. N. yığına giren olaylar, bir önceki yığının `max_varis`'inden sonra Kafka'ya varmış. Bu yüzden:

- en kısa gecikme = yazilma(N) − max_varis(N)
- en uzun gecikme = yazilma(N) − max_varis(N−1). Bu, yığındaki en erken olay için üst sınır; uyarı açısından bakılması gereken bu.

Hesap `analiz/tepe_analiz.py` ile yapıldı, ham çıktılar `kanit/kirilma-deneyi-tepe.txt`, `kanit/akis-tetik5.txt` ve `kanit/akis-checkpoint-yerel.txt` içinde. Pano 10 sn'de bir yenilendiği için ekranda görünmeye en fazla 10 sn daha eklenebilir.

**Tablo D.1.** Uyarı gecikmesi ölçümleri.

| Checkpoint | Tetik | Hız (olay/sn) | Yığın süresi ort / en uzun | Gecikme alt (ortanca) | Gecikme üst (ortanca) | Gecikme üst (en kötü) |
|---|---|---|---|---|---|---|
| S3 (SeaweedFS) | 10 sn | 50 | 12,3 / 16,1 sn | 13,9 sn | 24,9 sn | **29,9 sn** |
| S3 | 5 sn | 50 | 12,6 / 14,8 sn | 13,5 sn | 25,8 sn | 29,3 sn |
| S3 | 10 sn | 2000 | 15,7 / 21,0 sn | 15,9 sn | 30,5 sn | **37,5 sn** |
| S3 | 10 sn | 8000 | 14,1 / 16,2 sn | 14,7 sn | 28,7 sn | 31,5 sn |
| Yerel disk | 10 sn | 50 | 2,0 / 4,4 sn | 2,0 sn | 12,1 sn | **13,4 sn** |
| Yerel disk | 10 sn | 8000 | 4,2 / 5,7 sn | 4,6 sn | 14,7 sn | 16,1 sn |

İlk ölçümde (checkpoint S3'te) sınır tam sınırdaydı: saniyede 50 olayda bile en kötü gecikme 29,9 sn, yükte 37,5 sn. Tetiği 5 sn'ye indirmek bir şey değiştirmedi, çünkü yığın süresi 10 sn'nin üstündeydi. Spark'ın ilerleme raporundaki durum deposu süreleri nedeni gösterdi. Saniyede 500 olaylık bir yığında güncelleme toplam ~0,3 sn, ama durumun checkpoint'e yazılması (`commitTimeMs`) bölümler toplamında 9–24 sn sürüyordu. Her yığında iki durumlu operatör × 8 bölüm, S3'e küçük dosyalar yazıyor. SeaweedFS'te her yazma ayrı bir istek. Checkpoint'i makinenin diskine (`--checkpoint file:///kit/veri/checkpoint`, kapsayıcıya bağlı klasör) alınca `commitTimeMs` 0,4–0,5 sn'ye indi. Yığın süresi 2 sn'ye, en kötü uyarı gecikmesi 13,4 sn'ye düştü. Saniyede 8000 olayda 16,1 sn.

### D.2 Yeniden başlatma ve çökme deneyleri

#### Deney 1: iş yığınlar arasında öldürülüyor (`analiz/yeniden_baslatma_deneyi.sh`)

Üretici `--hiz 50 --sure 360 --gec-orani 0` ile çalışırken akış işi 20:18:26'da `kill -9` ile öldürüldü. Aynı checkpoint ile 60 sn sonra yeniden başlatıldı. İş hem veritabanına (update) hem S3'e (append, Parquet) yazıyordu. Sonuç `kanit/akis-yeniden-baslatma.txt` içinde:

**Tablo D.2.** Deney 1 sonuçları (`kanit/akis-yeniden-baslatma.txt`).

| | Değer |
|---|---|
| Kafka'daki tekrarsız geçerli olay | 17.513 |
| Tablodaki olay toplamı | 17.513 (kayıp 0) |
| Pencere bazında karşılaştırma | 1.393 pencerenin hepsi doğru, eksik 0, fazla 0 |
| `batch_gunlugu`: iki kez yazılan yığın | 0 (31 yığın, 31 farklı batch_id) |
| S3 append çıktısı | 796 kesinleşmiş pencere, iki kez yazılan 0, eksik/fazla 0 |

Kesinti 60 sn sürdü ama hiçbir olay kaybolmadı. İş, checkpoint'teki son ofsetten devam etti; arada Kafka'ya gelen olaylar ilk yığında okundu. Watermark olay zamanıyla ilerlediği ve iş dururken ilerlemediği için bu olaylar "geç" sayılıp atılmadı. Bu deneyde hiçbir yığın tekrar işlenmedi, çünkü öldürme iki yığının arasına denk geldi.

#### Deney 2: yığın veritabanına yazıldıktan sonra, ofset kaydedilmeden çökme (`analiz/cokme_deneyi.sh`)

En kötü an, yığının veritabanına yazılıp Spark'ın bunu checkpoint'e kaydedemediği an. Bunu rastlantıya bırakmamak için akış işine `--cokme-batch 8` seçeneği eklendi: 8. yığın veritabanında commit edildikten hemen sonra süreç `os._exit(1)` ile kapanıyor. Aynı checkpoint ile yeniden başlatınca Spark 8. yığını yeniden işledi (`kanit/akis-cokme-deneyi.txt`):

**Tablo D.3.** Deney 2 sonuçları (`kanit/akis-cokme-deneyi.txt`).

| | Değer |
|---|---|
| `batch_gunlugu`: yığın 8 | iki kez yazıldı (194 satır, 194 satır; 20:27:06 ve 20:27:34) |
| Kafka'daki tekrarsız geçerli olay | 11.674 |
| Tablodaki olay toplamı | 11.674 (kayıp 0, fazla 0) |
| Pencere bazında karşılaştırma | 995 pencerenin hepsi doğru |

#### Deney 3: aynı çökme, checkpoint yerel diskte (`AD=cokme-yerel EK="--checkpoint file:///kit/veri/checkpoint" analiz/cokme_deneyi.sh`)

Checkpoint'in yerini değiştirmek garantiyi değiştirmemeli. Deney 2 aynen tekrarlandı (`kanit/akis-cokme-yerel-deneyi.txt`): yığın 8 yine iki kez yazıldı (178 ve 178 satır). Kafka'daki 11.665 tekrarsız olayın hepsi tabloda, 992 pencerenin hepsi doğru.

### D.3 Üretici ayarları ölçümü (bölüm 8.2)

`kanit/akis-uretici-ayarlari.txt`: `--hiz 20000 --sure 5`, her ayar 3 koşu, ayrı ve 8 bölümlü konular.

**Tablo D.4.** Üretici ayarlarına göre koşu süreleri ve mesaj sayıları.

| Ayar | Koşu süreleri (sn) | Gönderilen olay (her koşu) | Kafka'daki mesaj (3 koşu) |
|---|---|---|---|
| `acks=all`, idempotent açık | 5,51 / 5,42 / 5,40 | 97.762 | 293.871 |
| `acks=1`, idempotent kapalı | 5,47 / 5,37 / 5,38 | 97.762 | 293.871 |
| `acks=1`, `--idempotent-kapali` | 5,46 / 5,35 / 5,40 | 97.762 | 293.871 |
| `acks=0` | 5,46 / 5,39 / 5,39 | 97.762 | 293.871 |

### D.4 Geç veri deneyinde sayıların okunuşu (bölüm 8.4)

- Üreticinin yazdığı "gönderilen" sayısı tekrarları içermiyor. Kafka'daki mesaj sayısı ise içeriyor (14.702 − 14.673 = 29 tekrar). Kafka'daki mesajları doğrudan saysaydık olay sayısını 29 fazla bulurduk. Akış işi tekrarları ayıkladığı için tablodaki toplam, Kafka'daki tekrarsız geçerli olay sayısıyla karşılaştırılıyor.
- 2 dakikalık watermark üç oranda da hiçbir olayı kaçırmadı. Üretici geç olayları en fazla 2 dakika geciktiriyor; watermark da en büyük olay zamanından 2 dakika geride, üstüne tetik süresi kadar ek pay var.
- 30 saniyelik watermark, 30 saniyeden geç gelen olayların hemen hepsini attı. Spark'ın ilerleme raporundaki "watermark nedeniyle atılan satır" sayısı bununla uyumlu: kart 608, %30'da 3.380, %50'de 5.632. Aradaki birkaç satırlık fark, tekrar ayıklamadan önce atılan tekrar kopyaları. Kartın oranında bile kayıp %4,13; bu, %1 sınırının 4 katı.
- Geç oranı arttıkça 2 dk watermark'ın sonucu değişmedi. Değişseydi bu, gecikmenin süresinden değil miktarından etkilendiğimiz anlamına gelirdi. Gecikme kartın sınırını (2 dk) aşarsa ne olduğu bölüm 11'de.

### D.5 Bölüm sayısının ayrıntılı hesabı (bölüm 8.1)

- Hacim küçük. Kartın tepe yükü 4.000 olay/s × 142,58 bayt = 570 KB/s (bölüm 4). Üretici deneyinde tek düğümlü Kafka'mız 5,4 sn'lik koşuda 97.762 olay aldı, yani en az 18.000 olay/s. Bu da tepe yükün 4,5 katı (`kanit/akis-uretici-ayarlari.txt`). Bölüm sayısını hacim belirlemiyor.
- Bölüm sayısını tüketici paralelliği belirliyor. Spark her Kafka bölümünü bir görevle okuyor ve makinemizde 8 çekirdek var. 3 bölümde (kitin varsayılanı) çekirdeklerin 5'i okuma sırasında boş kalırdı. 8'den fazlası bu makinede paralellik kazandırmaz.
- Anahtar sayısı yeterli. 200 sensör 8 bölüme bölündüğünde bölüm başına 25 sensör düşüyor. Ölçülen dağılım dengeli: 8 bölümlü deneme konusunda en dolu bölüm ÷ ortalama = 1,063 (bölüm 6.3).
- Gelecek: 10x'te (tepe 40.000 olay/s, 5,7 MB/s) hacim hâlâ küçük; 8 bölüm, 8 çekirdekli bir tüketiciye yetiyor. 100x'te (tepe 400.000 olay/s, 57 MB/s) tek makine yetmez ve tüketici sayısı artmalı. Bölüm sayısı da tüketici sayısının katı olacak şekilde (ör. 32 ya da 64) yükseltilmeli. Kafka bölüm sayısını sonradan artırmaya izin veriyor, ama artınca anahtarların bölümlere dağılımı değişiyor. Geçiş sırasında bir sensörün eski bölümdeki son olayıyla yeni bölümdeki ilk olayı arasında sıra garantisi kalmıyor. Bu yüzden büyüme bekleniyorsa bölüm sayısı baştan biraz geniş tutulmalı.
- Uygulama: Üretici konuyu ilk mesajda kendiliğinden 3 bölümle açmıştı. Konu silinip 8 bölümle yeniden oluşturuldu (`kanit/akis-konu.txt`).

## Ek E: Biçim karşılaştırmasının ayrıntısı (bölüm 5.1)

Aynı sorgu (Akdeniz bölgesi, Türkiye saatine göre ortalama sıcaklık):

**Tablo E.1.** Aynı sorgunun biçime göre süresi (ısınmadan sonra 3 koşu).

| Okunan biçim | Ortalama süre (3 koşu) | Koşular | Kaynak |
|---|---|---|---|
| JSON (şema elle verildi) | 1,459 s | 1,448 / 1,293 / 1,637 | `z2_sorgu_suresi_json` |
| Parquet + snappy (iskeletin yazdığı) | 1,379 s | 1,510 / 1,360 / 1,268 | `z2_sorgu_suresi_parquet_snappy` |
| Parquet + snappy | 1,075 s | 1,385 / 1,054 / 0,784 | `z2_codec_snappy_okuma_suresi` |
| Parquet + zstd | 1,151 s | 1,085 / 1,258 / 1,110 | `z2_codec_zstd_okuma_suresi` |
| Parquet + gzip | 0,677 s | 0,799 / 0,581 / 0,650 | `z2_codec_gzip_okuma_suresi` |
| Parquet, sıkıştırmasız | 0,741 s | 0,808 / 0,778 / 0,639 | `z2_codec_uncompressed_okuma_suresi` |

### Projection ve predicate pushdown

`kanit/explain-0-json-parquet.txt` dosyasında aynı sorgunun iki planı var:

**Tablo E.2.** İki planın okuma kısmı.

| | JSON | Parquet |
|---|---|---|
| `PushedFilters` | `[IsNotNull(bolge), EqualTo(bolge,Akdeniz)]` | `[IsNotNull(bolge), EqualTo(bolge,Akdeniz)]` |
| `ReadSchema` | `olay_zamani, bolge, sicaklik` | `bolge, olay_zamani, sicaklik` |
| `Batched` | false | true |

Planlar aynı görünüyor ama arkadaki iş farklı. JSON'da her satırın bütün metni diskten okunup ayrıştırılmak zorunda. Filtre ve sütun seçimi ancak ayrıştırmadan sonra uygulanabiliyor. Parquet'te yalnızca `ReadSchema`'daki üç sütunun verisi okunuyor (6 sütundan 3'ü). Satır grubu istatistikleri (en küçük ve en büyük değer) `bolge = 'Akdeniz'` koşulunu hiç sağlamayan blokları atlamaya izin veriyor. `Batched: true` da sütunların vektörel (toplu) okunduğunu gösteriyor. Bu farkın süreye yansıması bizim veri boyutumuzda ölçülemeyecek kadar küçük kaldı.

## Ek F: Ek ölçümler

### F.1 Aday bölüm anahtarlarında 8 bölümün satır sayıları (bölüm 6.1)

**Tablo F.1.** Spark hash bölümleyicisiyle 8 bölüme dağılım (3.000.000 satır).

| Anahtar | Farklı değer | 8 bölümdeki satırlar | Boş bölüm | En dolu ÷ ortalama |
|---|---|---|---|---|
| `sensor_id` | 200 (+ null) | 318.635 / 373.280 / 496.751 / 271.677 / 293.988 / 404.506 / 389.280 / 451.883 | 0 | 1,325 |
| `bolge` | 7 (+ null) | 0 / 1.288.793 / 1.170 / 853.849 / 0 / 0 / 420.418 / 435.770 | 3 | 3,437 |
| `tarih` | 14 | 0 / 428.580 / 428.570 / 214.285 / 1.071.425 / 428.570 / 214.285 / 214.285 | 1 | 2,857 |
| `saat` (Türkiye saati) | 24 | 499.075 / 627.469 / 250.199 / 499.353 / 0 / 374.913 / 374.687 / 374.304 | 1 | 1,673 |
| `sensor_id` + `saat` | 4.800 | 387.509 / 372.884 / 356.775 / 391.238 / 377.795 / 382.841 / 375.891 / 355.067 | 0 | 1,043 |
| `bolge` + tuz (0–3) | 28 | 754.792 / 217.538 / 108.936 / 641.842 / 535.762 / 209.939 / 108.771 / 422.420 | 0 | 2,013 |
| `bolge` + tuz (0–7) | 56 | 537.657 / 217.371 / 375.218 / 535.204 / 537.311 / 213.356 / 213.276 / 370.607 | 0 | 1,434 |

### F.2 Join stratejisi ölçümünün tek tek koşuları (bölüm 7.4)

Koşu süreleri (sırayla): broadcast 8,300 / 10,139 / 5,959 / 9,647 / 8,782 / 9,263 / 9,659 / 7,777; sort-merge 14,805 / 8,524 / 9,013 / 10,649 / 8,319 / 11,459 / 18,002 / 14,905; 200 bölüm 9,703 / 7,041 / 7,605 / 10,312 / 10,917 / 10,318 / 8,708 / 10,996 s.

`shuffle.partitions` 8 mi 200 mü? Kitin `spark-defaults.conf` dosyası bunu zaten 8 yapıyor. 200 ile ilk çalıştırmada fark yoktu (8,116 s'ye karşı 8,133 s), ikincisinde 200 daha yavaştı (10,250 s'ye karşı 9,025 s). Spark 3.5'te açık olan AQE, shuffle sonrası küçük bölümleri kendiliğinden birleştirdiği için fark beklenenden küçük. Bu ölçümle "8 daha iyi" diyemiyoruz; yalnızca 200'e çıkmanın bir şey kazandırmadığını söyleyebiliriz.

### F.3 Diğer kırılma noktaları (bölüm 11)

**Tablo F.2.** Bölüm 11'deki tablonun devamı.

| Kırılma noktası | Tetikleyen | Belirti / neye bakınca anlarız | Gerçek sistemde ne yaparız (kanıt) |
|---|---|---|---|
| **Akış işi yığın yazıldıktan sonra çökerse** | `--cokme-batch 8`: veritabanı commit'inden hemen sonra `os._exit` | `batch_gunlugu`'nda aynı `batch_id` iki kez görünüyor. | Bir şey yapmaya gerek yok: upsert sayesinde tablo Kafka ile birebir aynı kaldı (11.674 olay, 995 pencere). İkinci yazımı sorun yapmamak tasarımın parçası (bölüm 8.5). Kanıt: `kanit/akis-cokme-deneyi.txt` |
| **Akış işi öldürülürse** | `kill -9`, 60 sn sonra yeniden başlatma | Pano 60 sn boyunca güncellenmiyor. | Aynı checkpoint ile başlatmak: kayıp 0, tekrar 0, S3 append çıktısında iki kez yazılan pencere 0. Kanıt: `kanit/akis-yeniden-baslatma.txt` |
| **Kafka verisi `docker compose down` ile kayboluyor** | Sıfırdan çalıştırma testi için ana yığın `docker compose down` (`-v` olmadan) ile durduruldu ve yeniden başlatıldı | Konu listesi boştu: `sensorler` ve bütün deney konuları gitmişti. Birimler yerindeydi (TimescaleDB'deki 2,1 milyon satır duruyordu). Sebep: kitte `KAFKA_LOG_DIRS` yok, Kafka veriyi birime değil kapsayıcının `/tmp` klasörüne yazıyor. Kapsayıcı silinince veri de gidiyor. | `KAFKA_LOG_DIRS: /var/lib/kafka/data` eklendi. Kafka kapsayıcısı silinip yeniden oluşturulunca 242 mesajın hepsi duruyor. Ders: "birim bağlı" demek "veri orada" demek değil; kalıcılık bir kez kapsayıcı silinerek denenmeli. Eski checkpoint'ler artık var olmayan ofsetleri gösterdiği için yedeğe alındı. Kanıt: `kanit/kirilma-deneyi-kafka-kalicilik.txt` |
| **S3 sağlık denetimi IPv6'da takılıyor** | Kitin değiştirilmemiş hâli, Apple M1, `docker compose up -d` | `s3` kapsayıcısı sürekli `unhealthy`. Ona bağlı `spark`, `araclar` ve `s3-kur` hiç başlamıyor. Sebep: kapsayıcıda `localhost` önce `::1`'e çözülüyor, SeaweedFS yalnızca IPv4 dinliyor. | Sağlık denetiminde `127.0.0.1` kullanmak (README "Kitten farklar"). Kanıt: `kanit/kirilma-deneyi-ipv6.txt` |

### F.4 Toplu işin fiziksel planları (bölüm 7.2)

`kanit/explain-1.txt` dosyasındaki üç planın operatör zinciri, sadeleştirilmiş hâlde.

#### Toplu 1: `groupBy(bolge, saat_tr)`

```
Scan parquet (Delta) → Project → ObjectHashAggregate (kısmi) → Exchange hashpartitioning(bolge, saat_tr, 8)
→ ObjectHashAggregate (son) → Exchange rangepartitioning(bolge, saat_tr, 8) → Sort
```

#### Toplu 2: sensör başına sayım ve boyut tablosu

```
Scan parquet (Delta) → HashAggregate (kısmi) → Exchange hashpartitioning(sensor_id, 8) → HashAggregate (son)
Scan csv (sensorler.csv) → Filter → BroadcastExchange
→ BroadcastHashJoin LeftOuter BuildRight
```

#### Temizleme hattı

```
Scan json → Filter → Project → HashAggregate (kısmi) → Exchange hashpartitioning(olay_zamani, sensor_id, bolge, titresim, nem, sicaklik, 8)
→ HashAggregate (son) → BroadcastHashJoin LeftOuter BuildRight ← BroadcastExchange ← Scan csv
```

## Ek G: Ölçüm tablosu

Raporda geçen bütün ölçümler aşağıda (`kanit/olcumler.csv`, rapor oluşturulurken dosyadan okunuyor).

<!-- OLCUMLER -->
