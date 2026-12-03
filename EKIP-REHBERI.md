# Ekip rehberi: projeyi sıfırdan öğrenmek

Bu dosya Tunahan, Zeynep ve Behiç için. Hiçbir şey bilmediğini varsayarak başlıyor: önce kavramlar, sonra sistemimiz, sonra kararlarımız, en sonda sunum ve sorular. Baştan sona okumak yaklaşık bir saat sürer. Kodu açmak gerekmiyor.

Ayrıntı ve bütün ölçümler raporda: `rapor/BSM461_Proje_1A_G221210024.pdf`. Sunum: `sunum/BSM461_Proje_1A_G221210024_sunum.pdf`. Ne söyleyeceğimiz: `sunum/konusma-notlari.md`.

---

## 1. Hoca ne istiyor?

Ödev dosyasının tek cümlesi şu: "Bu sistemi ben kurdum, her parçasının neden orada olduğunu biliyorum ve nerede kırılacağını söyleyebilirim." Notun çoğu kod için değil, **kararlar ve gerekçeler** için veriliyor. Kural basit: her "daha iyi, daha hızlı" iddiasının yanında ölçülmüş bir sayı olmalı. Ölçmediğimiz sayıyı ölçmüş gibi yazarsak o bölüm sıfır.

Puanların dağılımı (100 üzerinden), en çok puanlılar:

| Bölüm | Puan | Bizde nerede |
|---|---|---|
| Z11: Sistem nerede kırılır, gerçekten deneyin | 20 | Rapor bölüm 11, bu dosyada bölüm 7 |
| Z5: Toplu iş (Spark) | 10 | Rapor bölüm 7 |
| Z8: Akış hattı (Kafka + Spark Streaming) | 10 | Rapor bölüm 8 |
| Sunum ve sorulara cevap | 10 | Bu dosyada bölüm 9 ve 10 |
| Z0: Mimari şema ve garanti tablosu | 8 | Rapor bölüm 3, sunumun 1. slaytı |

Teslim **11 Aralık 2026 Cuma 23.59**. Geç teslim kabul edilmiyor. SABIS'e iki PDF yüklenecek, kod GitHub'da açık depoda duruyor. Sunum 13. ya da 14. haftada, sıra kurayla belli olacak.

**Sunumun biçimi hoca tarafından belirlendi**, biz buna göre hazırladık:

| Dakika | Ne anlatılacak |
|---|---|
| 0–2 | Doldurulmuş omurga şeması: her kutuda ne var |
| 2–5 | En önemli iki kararımız ve ölçümleri |
| 5–7 | Sistem çalışırken: canlı gösterim ya da ekran kaydı |
| 7–9 | Nerede kırılır: denediğimiz kırılma ve sonucu |
| 9–10 | Analizden bir bulgu |
| 10–12 | Sorular |

Süre kesin, 10. dakikada sunum kesiliyor. Herkes en az bir bölümü anlatmak zorunda. **Sorular kişiye soruluyor**: "Bu watermark süresini neden seçtiniz?" sorusunu o kısmı anlatmayan üye de cevaplayabilmeli. Bu dosyanın asıl amacı bu.

---

## 2. Önce kavramlar

Sunumda bu kelimeler geçecek. Her birini kendi örneğimizle anlatıyorum.

**Olay (event).** Tek bir ölçüm. Bizde bir satır şöyle: "sensör 57, saat 14:03:12'de, Marmara bölgesinde, sıcaklık 23,4, nem 41, titreşim 0,12". JSON biçiminde, ortalama 142,58 bayt.

**Akış ve toplu.** Akış: veri gelirken, saniyeler içinde cevap vermek ("şu an hangi sensör arızalı?"). Toplu: birikmiş geçmiş veriye bakmak ("14 gün boyunca hangi saatlerde arıza çok?"). Projede ikisini de kurduk.

**Kafka.** Olayların sırayla yazıldığı bir kuyruk. Postane rafı gibi düşün: üretici mektubu rafa koyar, okuyucu kendi hızında alır. Okuyucu çökerse mektuplar rafta bekler, kaybolmaz.
- **Konu (topic):** Rafın adı. Bizimki `sensorler`.
- **Bölüm (partition):** Raf 8 bölmeye ayrılmış. Her bölmeyi ayrı bir işçi okuyabilir, böylece paralel çalışılır.
- **Anahtar (key):** Hangi bölmeye gideceğini belirler. Anahtarımız `sensor_id`. Aynı sensörün olayları hep aynı bölmeye gider, o yüzden kendi içinde sırası bozulmaz.
- **Ofset (offset):** Bölmedeki sıra numarası. "7. bölmede 12.345. mesajdayım" demek.
- **acks=all, idempotent:** Üretici, Kafka "aldım" diyene kadar mesajı bırakmıyor. İdempotent ayarı, aynı mesajı yeniden denerken iki kopya oluşmasını engelliyor.

**Spark.** Büyük veriyi parçalara bölüp aynı anda işleyen motor. Bizde hem toplu iş hem akış işi Spark ile çalışıyor.
- **Shuffle (Exchange):** Satırları makineler/görevler arasında yeniden dağıtmak. Örneğin "bölgeye göre topla" demek, aynı bölgenin satırlarını aynı yere toplamak demek. Pahalı bir adım.
- **Broadcast join:** Küçük tabloyu (200 satırlık sensör listesi) her göreve kopyalamak. Büyük tablo yerinden kıpırdamıyor, shuffle yok.
- **explain():** Spark'ın "bu sorguyu şöyle çalıştıracağım" planı. Hoca bunu istedi: `kanit/explain-1.txt`.

**Pencere (window).** Akışta sayma aralığı. Biz 1 dakikalık pencere kullanıyoruz: "sensör 57, 14:03–14:04 arasında kaç olay, kaç anomali".

**Geç veri ve watermark.** Bazı olaylar ağda gecikip geç geliyor. Kartımıza göre olayların %5'i 2 dakikaya kadar geç. Watermark, Spark'a "bir pencereyi en fazla ne kadar açık tutayım, ondan sonra gelen olayı at" diyen süre. Biz 2 dakika seçtik.

**Çıkış modu (update).** Spark sonucu ne zaman yazacak? "Append" modunda pencere kesinleşince, yani watermark dolunca yazar (2 dk bekler). "Update" modunda her 10 saniyede o ana kadarki sayıyı yazar, geç olay gelince aynı satırı günceller. Biz update kullanıyoruz, bu yüzden 2 dk watermark uyarıyı geciktirmiyor.

**Tetik (trigger).** Spark'ın kaç saniyede bir yeni olayları işlediği. Bizde 10 sn.

**Checkpoint.** Spark'ın "nerede kaldım" defteri: hangi ofsete kadar okudum, açık pencerelerin ara sayıları ne. İş çökerse bu defterden devam eder.

**Upsert.** Veritabanına "bu anahtar varsa güncelle, yoksa ekle" diye yazmak. Anahtarımız (sensör, pencere). Aynı sonucu iki kez yazsak tablo değişmez. Çökmeden sonra güvenle yeniden başlatabilmemizin nedeni bu.

**Teslim garantileri.**
- En az bir kez: hiçbir olay kaybolmaz ama bazısı iki kez işlenebilir.
- Tam bir kez: her olay bir kez sayılır.
- Bizim durumumuz: Kafka'dan en az bir kez okuyoruz, upsert sayesinde sonuç tam bir kez gibi.

**Parquet ve sıkıştırma.** JSON satır satır, her satırda alan adları tekrar ediyor. Parquet sütun sütun saklıyor ve sıkıştırıyor. Bizim veride JSON 430,7 MB, zstd'li Parquet 35,5 MB (12,12 kat küçük). Sorgu sadece ihtiyacı olan sütunları okuyor (projection pushdown) ve filtreyi dosya okunurken uyguluyor (predicate pushdown).

**S3 (nesne deposu).** Dosyaları saklayan depo. Bizde SeaweedFS, Amazon S3 ile aynı arayüzü konuşuyor. Klasör kavramı yok; `ham/iot/tarih=2026-11-16/` gibi ön ekler var. Tarihe göre ayırmamızın nedeni, "şu günü oku" sorgusunun sadece o klasörü okuması.

**Delta Lake.** Parquet dosyalarının yanında bir işlem günlüğü tutuyor. Yazma bitmeden yeni sürüm "onaylanmıyor", okuyucu eski sürümü görmeye devam ediyor. Ayrıca eski sürümleri okuyabiliyoruz (`versionAsOf`, zaman yolculuğu).

**TimescaleDB.** PostgreSQL'e zaman serisi eklentisi. Tabloyu zamana göre parçalıyor, "şu sensörün son 10 dakikası" gibi sorgular sadece ilgili parçayı okuyor.

**p99.** Sorguların %99'unun bu sürenin altında bittiği değer. Kart p99 ≤ 50 ms istiyor; bizde ölçülen en kötü 11,3 ms.

**Grafana.** Pano. TimescaleDB'den okuyup tablo ve grafik çiziyor, 10 sn'de bir yeniliyor.

**Docker / docker compose.** Bütün bu programları (Kafka, Spark, S3, veritabanı) bilgisayarımızda ayrı kutular (kapsayıcı) içinde çalıştırıyor. `docker compose up -d` hepsini açar, `docker compose stop kafka` sadece Kafka'yı durdurur.

---

## 3. Konumuz: senaryo kartı ve dört soru

Grup kodumuz **G221210024** (üç numaradan en küçüğü, Tunahan'ınki). Şubemiz **1A**, şablonumuz **3: IoT sensör telemetrisi**. Grup kodu iki şeyi belirliyor: üreticinin bize özel ürettiği veri ve senaryo kartımız (`kanit/senaryo.txt`).

| Kartın koşulu | Ne demek |
|---|---|
| 200 sensör, saniyede 2.000 ölçüm, yoğun saatte 2 katı | Sistemin taşıması gereken yük |
| Uyarı en geç 30 sn'de | Sensörde sorun olunca 30 sn içinde panoda görmeliyiz |
| Olayların %5'i en fazla 2 dk geç | Ağda gecikenler var |
| Sayıma girmeyen olay en fazla %1 | Geç gelenleri atarsak en fazla %1 |
| Ham veri 1095 gün (3 yıl) | Disk hesabı buna göre |
| Servis sorgusu p99 ≤ 50 ms | Sorguların %99'u 50 ms'nin altında |

Gerçek sensörümüz yok. Kitteki `araclar/uretici.py` sensörleri taklit ediyor. Veride bilerek bozukluklar var: tekrar eden olaylar, eksik alanlar, geç gelenler.

Hoca 2 akış, 2 toplu soru istedi:
- **Akış 1:** Son 10 dakikada titreşimi 1,0'ı geçen sensörler (arıza belirtisi).
- **Akış 2:** 60 saniyedir hiç olay göndermeyen (susan) sensörler.
- **Toplu 1:** Bölgelere ve günün saatine göre sıcaklık ve titreşim nasıl değişiyor?
- **Toplu 2:** Hangi sensör ne kadar veri kaybediyor, hangi model daha çok anomali üretiyor?

---

## 4. Sistemimiz: bir olayın yolculuğu

Şekil: `rapor/sekiller/mimari.png` ve sunumun 1. slaytı. İki hat var, sonuçları aynı veritabanında birleşiyor.

**Akış hattı (üst satır, turuncu):**
1. Üretici her sensör için olay üretip Kafka'nın `sensorler` konusuna yazıyor. Anahtar `sensor_id`, 8 bölüm.
2. Spark akış işi (`is/akis_iskelet.py`) her 10 sn'de Kafka'dan yeni olayları alıyor.
3. Olayları sensör başına 1 dakikalık pencerelerde sayıyor; titreşimi 1,0'ı geçenleri anomali sayıyor.
4. Sonucu TimescaleDB'deki `sensor_dakika` tablosuna upsert ediyor.
5. Grafana bu tablodan okuyup panoyu 10 sn'de bir yeniliyor. Akış 1 ve Akış 2 birer görünüm (`anomali_son10dk`, `susan_sensorler`).

**Toplu hat (alt satır, mavi):**
1. Üretici 14 günlük, 3 milyon olaylık geçmişi S3'e gün klasörlerine JSON olarak yazıyor (430,7 MB).
2. Spark toplu iş (`is/toplu_is.py`) temizliyor: tekrarları atıyor, `sensor_id`'si olmayanları karantina tablosuna ayırıyor.
3. 200 satırlık sensör tablosuyla (model, kurulum yılı) broadcast join yapıyor.
4. Sonucu tarihe göre bölümlenmiş, zstd sıkıştırmalı Delta tablosuna yazıyor; Toplu 1 ve Toplu 2'yi hesaplıyor.
5. `is/servis_yukle.py` sonuçları aynı TimescaleDB'ye taşıyor. Pano iki hattı yan yana gösteriyor.

**Tek makine sadeleştirmeleri** (hocanın sorduğu şey): bizde her şey tek kopya, tek Kafka düğümü, güvenlik kapalı. Üretimde Kafka 3 düğüm ve `min.insync.replicas=2`, veritabanı en az 2 kopya, checkpoint kopyalı diskte olmalı.

---

## 5. Kararlarımız ve neden

Her kararın yanında bir ölçüm var.

### 5.1 Watermark 2 dk + update modu (sunumda Karar 1)

**Sorun:** Kart hem "30 sn'de uyarı" hem "2 dk geç gelenleri de say" diyor. 2 dk beklersek uyarı geç kalır gibi görünüyor, beklemezsek geç gelenleri kaybediyoruz.

**Çözüm:** Update modu. Spark pencere kapanmasını beklemeden her 10 sn'de ara sayıyı yazıyor, geç olay gelince aynı satırı güncelliyor. Watermark uyarının zamanını değil, geç olayın ne kadar süre kabul edileceğini belirliyor.

**Ölçüm** (`kanit/akis-gec-*-dogrulama.txt`): aynı üretici, iki watermark.

| Geç olay oranı | 30 sn watermark: kaybolan | 2 dk watermark: kaybolan |
|---|---|---|
| %5 (kart) | %4,13 | %0 |
| %30 | %23,06 | %0 |
| %50 | %38,68 | %0 |
| %5 ama gecikme 5 dk'ya kadar | %4,69 | %3,00 |

30 sn seçseydik kartın %1 sınırını kart oranında bile 4 kat aşardık. Son satırı dürüstlük için tutuyoruz: gecikme 5 dk'ya uzarsa 2 dk da yetmiyor. Kartın sınırı 2 dk olduğu için 2 dk seçtik.

### 5.2 Checkpoint'i yerel diske aldık

İlk kurulumda checkpoint S3'teydi. Uyarı gecikmesini ölçünce saniyede 50 olayda bile en kötü 29,9 sn, 2.000 olayda 37,5 sn çıktı: sınırı aşıyorduk. İlk akla gelen tetiği 10 sn'den 5 sn'ye indirmekti; denedik, 29,3 sn çıktı, işe yaramadı. Spark'ın ilerleme raporunda her yığının ~10 sn'sinin durumu S3'e yazmaya gittiğini gördük. Checkpoint'i yerel diske alınca en kötü 13,4 sn, saniyede 8.000 olayda bile 16,1 sn.

**Bedeli:** Disk giderse checkpoint gider. Üretimde kopyalı disk gerekir. Checkpoint kaybolunca ne olduğu bölüm 7'de.

### 5.3 Delta Lake (sunumda Karar 2)

**Deney** (`kanit/atomik-yazma-deneyi.txt`): 3 milyon satırlık tablonun üstüne yazarken işi zorla öldürdük.
- Çıplak Parquet: Spark önce eski dosyaları siliyor, yenileri yarım kalıyor. Tablo **okunamıyor**, şema bile çıkarılamıyor.
- Delta: işlem günlüğüne yeni sürüm eklenmediği için okuyucu eski sürümü görüyor, 2.992.895 satırın hepsi orada. Arta kalan 25 sahipsiz dosya VACUUM ile temizleniyor.

**Bedeli:** Delta yazması 41,4 sn, Parquet 16,6 sn. Toplu iş zaten dakikalar sürdüğü için sorun değil.

### 5.4 Diğer kararlar (soru gelirse)

- **Kafka 8 bölüm:** Spark'ta 8 çekirdek var, her bölümü bir görev okuyor. Hacim sınır değil, tepe yük 570 KB/s. 200 sensör 8 bölüme dengeli dağılıyor (en dolu ÷ ortalama 1,06).
- **Bölüm anahtarı:** `bolge` ile en dolu ÷ ortalama 3,44 (sıcak nokta), `sensor_id` + saat ile 1,04. Bölge kötü anahtar.
- **Broadcast join:** Sensör tablosu 200 satır, 6.421 bayt. 8 koşunun ortancası broadcast 9,02 sn, sort-merge 11,05 sn. `kanit/explain-1.txt`'te `BroadcastHashJoin` görünüyor.
- **zstd:** Snappy'den %20 küçük (35,5 MB'a karşı 44,5 MB). Okuma hızında anlamlı fark ölçemedik, hız iddiamız yok.
- **Küçük dosyalar:** Spark her günü 8 dosyaya bölüyordu, 112 tane 0,4 MB'lık dosya. Tarihe göre yeniden bölümleyince günde 1 dosya; sayma süresi 0,46 sn'den 0,22 sn'ye indi.
- **TimescaleDB:** Bütün sorgular "şu sensörün şu zaman aralığı". Ölçülen p99 en fazla 11,3 ms (pgbench, her sorgu 1.000 kez).

---

## 6. Ölçek hesabı (Z1)

- Günlük ham veri: 2.000 olay/s × 142,58 bayt × 86.400 s = **24,64 GB/gün**.
- 3 yılda (1095 gün) ham JSON: **26,98 TB**. Bilgisayarımızın diski 245 GB, 10 günde dolar.
- zstd'li Parquet ile 12,12 kat küçük: **2,23 TB**. Yine tek makineye sığmıyor.
- Sonuç: akış hızı tek makineye sığıyor, 3 yıllık saklama sığmıyor. Ham veri için dağıtık nesne deposu şart.

---

## 7. Kırılma deneyleri (en çok puanlı kısım: 20 puan)

Hoca "hiç kırılmaz" cevabına sıfır veriyor. Toplam 12 kırılma deneyi yaptık, en önemlileri:

| Ne yaptık | Ne oldu | Nasıl düzeldi |
|---|---|---|
| Kafka'yı 90 sn durdurduk | Üretici veri kaybetmedi (29.304 olayın hepsi Kafka'da). Akış işi 60 sn sonra `TimeoutException` ile öldü, Kafka gelince kendi başına dönmedi. Panoda 200 sensörün hepsi aynı anda "susmuş" göründü | Aynı checkpoint ile yeniden başlatınca kaçırdığı 24.577 olayı iki yığında yakaladı, kayıp 0 |
| Veritabanını kapattık | Akış işi öldü, pano hata gösterdi | Yeniden başlatınca kayıp 0, tekrar 0 |
| İşi, veritabanına yazdıktan hemen sonra öldürdük | Aynı yığın iki kez yazıldı | Upsert sayesinde tablo Kafka ile birebir aynı |
| Checkpoint'i sildik | `earliest` ile başlatınca baştan okudu, kayıp 0. `latest` ile 2.289 mesaj atlandı, kayıp %21,9 | Checkpoint kalıcı, kopyalı diskte tutulmalı |
| Saniyede 8.000 olay gönderdik | Hepsi sayıldı. İlk zorlanan kapasite değil uyarı süresi oldu | Checkpoint'i yerel diske almak |
| Toplu ve akış işini aynı anda çalıştırdık | Bellek yetti ama akış yığınları 36,5 sn'ye uzadı | İkisini aynı anda çalıştırmamak |
| Kafka'yı `docker compose down` ile kapatıp açtık | Kafka verisi tamamen silinmişti; kitin ayarında eksik vardı | `KAFKA_LOG_DIRS` ayarını düzelttik |

Her deneyde üç şeyi söyleyebilmeliyiz: ne gördük, neye bakınca gördük, gerçek sistemde ne yapardık. Örnek: "Panoda bütün sensörler aynı anda sustu. Bir sensör susarsa sensöre bakarız, 200'ü birden susarsa hatta bakarız. Gerçek sistemde akış işi bir gözetmen altında çalışırdı (ör. `restart: on-failure`), panoda da 'bütün sensörler sustu' için ayrı bir hat arızası göstergesi olurdu."

---

## 8. Verimizde ne bulduk?

1. **Titreşim anomalileri saate bağlı.** Yedi bölgenin hepsinde en çok anomali akşam 21.00'de.
2. **TX-200 modeli sorunlu.** Anomali oranı %1,17, diğer dört model %0,30 civarı. Yaklaşık 4 kat.
3. **Veri kaybı modelle değil sensör numarasıyla ilgili.** %20'nin üstünde kaybeden 15 sensörün hepsi 13'ün katı; %7–10 kaybeden 8 sensörün hepsi 23'ün katı. Bunlar beş modele de dağılmış.

Beklenen olay sayısını 200 sensörün 14 gündeki ortancası (15.338) olarak aldık. Rastgele dalgalanma bunun karekökü kadar, yani %0,81. O yüzden %1–5 arası kaybı gerçek kayıp saymadık.

**Kirli veri** (rapor bölüm 10): 5.905 tekrar eden olayı attık; `sensor_id`'si olmayan 1.203 kaydı silmedik, karantina tablosuna ayırdık (kanıt kaybolmasın diye); bölgesi eksik 1.169 kaydı sensör tablosundan doldurduk.

**KVKK:** Veride ad, telefon gibi doğrudan kişiyi gösteren alan yok. Ama bir sensör bir eve kuruluysa `sensor_id` adresle eşleşip kişinin davranışını ele verebilir. Sensör–adres eşlemesini tutmuyoruz, konumu sadece bölge düzeyinde gösteriyoruz.

---

## 9. Sunumda kim ne anlatıyor

| Dakika | Slayt | Konu | Kim |
|---|---|---|---|
| 0–1 | 1 | Omurga: iki hat, tek servis deposu | Tunahan |
| 1–2 | 2 | Kart ve ölçek: 24,64 GB/gün, 3 yılda 26,98 TB | Tunahan |
| 2–3,5 | 3 | Karar 1: watermark 2 dk, uyarı yine 30 sn içinde | Tunahan |
| 3,5–4,5 | 4 | Checkpoint S3'ten yerel diske | Tunahan |
| 4,5–5 | 5 | Karar 2: Delta, yarıda kesilen yazma tabloyu bozmuyor | Zeynep |
| 5–7 | 6 | Canlı gösterim: Grafana | Zeynep |
| 7–8 | 7 | Kafka'yı 90 sn durdurduk | Behiç |
| 8–9 | 8 | Aynı checkpoint ile kayıp 0, checkpoint gidince %21,9 | Behiç |
| 9–10 | 9 | Bulgu: anomali modele, kayıp sensör numarasına bağlı | Behiç |
| 10–12 | 10 | Sorular | Hepimiz |

Her slaytta ne söyleneceği `sunum/konusma-notlari.md` içinde. Kendi slaytlarını sesli olarak en az iki kez prova et, süre tut.

**Herkesin ezbere bilmesi gereken sayılar:** 2.000 olay/s · 30 sn uyarı · 2 dk watermark · 30 sn watermark %4,13 kaybetti · en kötü uyarı 13,4 sn · p99 11,3 ms · Kafka 90 sn kapalı, kayıp 0 · checkpoint gidince `latest` ile %21,9 kayıp · TX-200 %1,17.

---

## 10. Hocanın sorabileceği sorular

Kısa cevaplar. Cevabın sonunda kanıt dosyasını söylemek iyi izlenim bırakır.

**Neden 2 dk watermark?** Kart %5 olayın 2 dk'ya kadar geç geldiğini söylüyor. 30 sn watermark kart oranında %4,13 kaybetti, sınır %1. 2 dk hiç kaybetmedi. Update modu sayesinde uyarı gecikmiyor. (`kanit/akis-gec-*-dogrulama.txt`)

**Watermark 2 dk ise uyarı nasıl 30 sn'de çıkıyor?** Update modunda Spark pencereyi kapatmayı beklemeden her 10 sn'de ara sayıyı yazıyor. Watermark sadece pencerenin ne kadar süre açık kalacağını belirliyor.

**Neden 8 bölüm?** Spark 8 çekirdekle 8 görev açıyor, her bölüm bir görev. Hacim için gerekmiyor. Sonradan bölüm sayısını artırmak anahtar–bölüm eşlemesini değiştirir, sıra garantisi bozulur; o yüzden baştan hesapladık.

**Sıra garantisi nerede geçerli?** Sadece aynı bölüm içinde. Anahtar `sensor_id` olduğu için bir sensörün olayları kendi içinde sıralı. Sensörler arasında sıra garantisi yok, ihtiyacımız da yok.

**Tam bir kez mi, en az bir kez mi?** Kafka'dan en az bir kez okuyoruz. (sensör, pencere) üzerine upsert yaptığımız için aynı yığın iki kez yazılsa sonuç değişmiyor. Bunu bilerek denedik, tablo Kafka ile birebir aynı kaldı.

**Kafka düğümü ölürse ne olur?** Bizde tek düğüm, akış işi 60 sn sonra ölüyor. Üretimde 3 düğüm, `replication.factor=3`, `min.insync.replicas=2`: bir düğüm ölse de yazma devam eder.

**CAP / PACELC'de neredesiniz?** Bölünmede tutarlılığı seçiyoruz (C), normalde de gecikme yerine tutarlılığı (PC/EC). Yanlış uyarı vermektense birkaç saniye beklemek daha iyi. Veritabanı kapanınca pano boş değil hata gösterdi; yanlış bir "her şey normal" görüntüsü vermedi.

**Neden Delta, düz Parquet değil?** Yazma yarıda kesilince Parquet okunamaz hale geldi, Delta eski sürümü verdi. Kanıt: `kanit/atomik-yazma-deneyi.txt`. Ayrıca DESCRIBE HISTORY ve versionAsOf ile eski sürümü okuyabiliyoruz (`kanit/delta-history.txt`).

**S3'ün HDFS'e göre bedeli ne?** Klasör yok, listeleme sayfa sayfa yapılıyor, dosya çoksa yavaş. Atomik yeniden adlandırma yok; Spark'ın "geçici klasöre yaz, sonra taşı" yöntemi S3'te yarım çıktı bırakabiliyor. Delta bunu işlem günlüğüyle çözüyor.

**explain'deki Exchange'ler neden orada?** Toplu 1'de bölge ve saate göre toplamak için aynı grubun satırları aynı yere gelmeli (birinci Exchange), sonra sıralamak için ikinci Exchange. Toplu 2'de sensör başına toplama için bir Exchange; join broadcast olduğu için join tarafında Exchange yok.

**Neden TimescaleDB, MongoDB ya da Elasticsearch değil?** Bütün sorgularımız zaman aralığı okuması ve sensör tablosuyla birleştirme. TimescaleDB tabloyu zamana göre parçalıyor, SQL join ve upsert hazır. Ölçülen p99 11,3 ms.

**Monoton artan anahtar riski?** Zaman sürekli arttığı için sadece zamana göre bölersek bütün yeni yazılar "şimdi"nin parçasına gider, o düğüm bütün yükü taşır. Tek makinede sorun değil. Dağıtık kurulumda dağıtım anahtarı `sensor_id`'nin hash'i olmalı, her düğümün içinde zamana göre parçalama sürer (rapor 9.4).

**Checkpoint kaybolursa ne olur?** `latest` ile başlatırsan aradaki olaylar atlanır, bizde %21,9 kayıp. `earliest` ile baştan okur, upsert sayesinde sonuç bozulmaz ama yavaş. Doğru çözüm checkpoint'i kaybetmemek: kopyalı disk.

**Kirli veriyi neden silmediniz?** Tekrarları sildik. `sensor_id`'si olmayanları silmedik çünkü üreticide ya da iletimde bir hata varsa kanıtı da silmiş oluruz; karantina tablosunda duruyorlar.

**Yapay zekâ kullandınız mı?** Evet, beyan ettik (rapor bölüm 12). Kodun büyük kısmı Claude Code ile yazıldı. Kararları ve sayıları ölçümlerle biz doğruladık; her sayı `kanit/olcumler.csv` içinde.

---

## 11. Canlı gösterim (Zeynep, slayt 6)

Sunumdan 3 dakika önce bilgisayarda:

```bash
cd BSM461_Proje_1A_G221210024
docker compose up -d
docker compose --profile servis-ts up -d
docker compose exec spark spark-submit is/akis_iskelet.py          # açık kalır
docker compose exec araclar python araclar/uretici.py --grup G221210024 --sablon iot --hiz 50   # ikinci terminal
```

Tarayıcıda http://localhost:3000 açık dursun. Gösterilecek: Akış 1 tablosunun 10 sn'de bir değişmesi, dakika başına olay grafiğinin ilerlemesi, aşağıda toplu hattın sonuçları. Söylenecek cümle: "Grafana sadece TimescaleDB'yi okuyor, iki hattın sonucu orada birleşiyor."

Bir şey aksarsa uğraşma: slayttaki ekran görüntüsüyle anlat ve geç. Hoca da yedek kayıt öneriyor; sunumdan önce QuickTime ile 1 dakikalık ekran kaydı almak iyi olur.

---

## 12. Kendi bilgisayarında çalıştırmak

README'deki "Bizim hattımızı sıfırdan çalıştırmak" bölümünü sırayla izle. Dikkat: Kafka konusunu 8 bölümle açma adımını atlarsan akış işi hata verir. Hoca README ile sıfırdan kurulumu rastgele gruplarda deniyor; teslimden önce Zeynep ya da Behiç kendi bilgisayarında bir kez denemeli.

| Klasör | İçinde ne var |
|---|---|
| `is/` | Asıl işler: `toplu_is.py`, `akis_iskelet.py`, `servis_yukle.py` |
| `analiz/` | Deney betikleri ve ölçüm araçları |
| `kanit/` | Deney çıktıları, ekran görüntüleri, `olcumler.csv` (bütün ölçümler) |
| `rapor/` | Rapor bölümleri ve PDF |
| `sunum/` | Sunum PDF'i ve konuşma notları |
| `servis/`, `grafana/` | Veritabanı şeması ve pano ayarları |

---

## 13. Teslime kadar kalan işler

1. **Katkı beyanı** (rapor bölüm 13): Tablodaki iş bölümünü üçümüz okuyup gerçekte kim ne yaptıysa ona göre düzeltelim, sonra onay sütununa adımızı yazalım.
2. **Sıfırdan kurulum denemesi:** Zeynep ya da Behiç README ile bir kez.
3. **Teslim etiketi** (11 Aralık'tan önce, son değişiklikten sonra):
   ```bash
   git tag -f teslim
   git push -f origin teslim
   git rev-parse teslim
   ```
   Çıkan commit kimliğini `rapor/01-kapak.md` dosyasındaki "Teslim commit'i" satırına yaz, `python3 analiz/rapor_pdf.py` ile PDF'i yeniden üret.
4. **SABIS'e tek kişi yükler:** `rapor/BSM461_Proje_1A_G221210024.pdf` ve `sunum/BSM461_Proje_1A_G221210024_sunum.pdf`.
5. **Prova:** Üçümüz birlikte bir kez, süre tutarak. 10. dakikada kesiliyor.
