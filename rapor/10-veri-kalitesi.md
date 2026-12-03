# 10. Veri kalitesi (Z10)

## Kusur örnekleri

Kitin üreticisi veriye bilerek dört kusur ekliyor. Kendi grup kodumuzla (`G221210024`) 17.11.2026'da üretilen veride ölçtüklerimiz aşağıda. Değiştirilmeden alıntılanan örnek mesajlar ve alan bazında sayılar Ek C'de, bütün sayılar `kanit/olcumler.csv` dosyasında.

**Tablo 10.1.** Kusurlar ve ölçülen miktarları.

| Kusur | Ölçülen | Veri |
|---|---|---|
| Çarpık anahtar | Sensör düzeyinde zayıf: en çok gönderen ortalamanın 1,10 katı, en az gönderen 0,66 katı. Bölüm düzeyinde belirgin: 3 bölümde 743 / 637 / 554 mesaj (en dolu / ortalama = 1,15) | Akış (1934 mesaj), toplu (200.000 satır) |
| Geç olay | 1934 mesajın 93'ü 5 sn'den geç (%4,81; kartta %5). En büyük gecikme 118,7 sn (kartta en fazla 2 dk) | Akış |
| Tekrar eden olay | 200.000 satırın 427'si birebir tekrar (%0,21). Akışta 1930 olay için Kafka'da 1934 mesaj | Toplu, akış |
| Kirli kayıt | 182 kayıtta alan yok, 195 kayıtta değer `null`, toplam 377 (%0,19). Akışta 1 kayıt | Toplu, akış |

Kusur sayılmayan ama ayırt edilmesi gereken bir durum daha var: titreşimi 1,0'ın üstünde 782 gerçek anomali. Bunlar temizlikte atılmıyor, çünkü Akış 1 sorusunun aradığı şey tam olarak bu.

## Kirli veri tablosu ve kararlar

3.000.000 satırlık toplu veri (`--toplu 3000000 --gun 14`), `is/toplu_is.py` çıktısı (`kanit/olcumler.csv`, `z10_*` satırları). Spark'ta "alan yok" ile "alan var ama null" aynı görünüyor; bu yüzden ikisi birlikte sayıldı.

| Kusur | Kayıt sayısı | Ne yaptık | Neden |
|---|---|---|---|
| Tekrar eden olay (bütün alanları aynı) | 5.905 (%0,197) | Biri bırakıldı, diğerleri atıldı (`dropDuplicates`, bütün alanlar) | Ortalamayı neredeyse değiştirmiyor (0,00006 °C) ama sayımları şişiriyor; sensör başına en çok 51 olay, kayıp oranında %0,33 (bölüm 6.6). |
| `sensor_id` yok | 1.203 (tekrar ayıklandıktan sonra 1.200) | Atılmadı, `s3a://tablolar/iot_karantina` tablosuna yazıldı | Hiçbir sensöre bağlanamıyor, iki soruda da kullanılamıyor. Ama silmek, üreticide ya da iletimde bir hata olduğunda kanıtı da silmek olur. |
| `bolge` yok | 1.170 | 1.169'u `sensorler.csv`'den dolduruldu (`bolge_dolduruldu` sütunuyla işaretli) | Sensörün bölgesi sabit, boyut tablosunda doğru değer var. Kalan 1 kayıtta `sensor_id` de yok, o karantinada. |
| `sicaklik` yok | 1.198 | Kayıt tutuldu; ortalamaya girmiyor | Olay geldi, yani sensör konuşuyor; Toplu 2'nin kayıp hesabında sayılması gerekiyor. `avg` boş değerleri atlıyor. |
| `nem` yok | 1.216 | Kayıt tutuldu | Aynı neden; sorularımızda nem kullanılmıyor. |
| `titresim` yok | 1.186 | Kayıt tutuldu; anomali sayılmıyor | `titresim > 1,0` koşulu boş değerde yanlış döner. |
| Yüksek titreşim (> 1,0) | 12.076 ham / 12.054 tekrarsız | Atılmadı, `anomali = true` olarak işaretlendi | Kusur değil, Akış 1 ve Toplu 2'nin aradığı şey. Dağılımda 0,5 ile 1,5 arasında yalnızca 1 kayıt var; normal ölçümlerle anomaliler arasında belirgin bir boşluk olduğu için eşiği 1,0'a koyduk. |

## KVKK notu

Olaylardaki alanlar `olay_zamani`, `sensor_id`, `bolge`, `sicaklik`, `nem` ve `titresim`. Boyut tablosundaki alanlar `model` ve `kurulum_yili`. Bunların hiçbiri ad, kimlik numarası, telefon ya da e-posta gibi bir kişiyi doğrudan tanımlayan bilgi değil. Ölçülen şey makine ve ortam değerleri.

Yine de dolaylı tanımlama riski var:
- Bir sensör bir eve, küçük bir işletmeye ya da tek kişinin çalıştığı bir yere kuruluysa, `sensor_id` o adresle eşleştirilebilir. Bu durumda zaman damgalı sıcaklık, nem ve titreşim verisi kişinin davranışını ele verebilir (evde olup olmadığı, makinenin ne zaman çalıştığı). O noktada veri kişisel veri sayılır.
- Bizim veride konum yalnızca 7 büyük bölge düzeyinde. Bu tek başına bir kişiyi göstermez. Ama sensör–adres eşlemesi başka bir tabloda tutuluyorsa ikisi birleştirildiğinde risk doğar.

Yaptıklarımız ve yapacaklarımız:
- Projede sensör–adres ya da sensör–müşteri eşlemesi tutmuyoruz. `sensorler.csv`'de yalnızca bölge, model ve kurulum yılı var.
- Panoda ve raporda bölge düzeyinden daha ayrıntılı konum göstermeyeceğiz.
- Gerçek bir sistemde sensör kimliği ile adres eşlemesi ayrı, erişimi kısıtlı bir tabloda tutulmalı. Analiz tarafına yalnızca takma ad (`sensor_id`) gelmeli. Ham veri 1095 gün saklanacağı için saklama süresinin amacı (bakım ve arıza analizi) açıkça yazılmalı, süre dolunca veri silinmeli.
- Kitte güvenlik kapalı (şifre ve TLS yok). Bu yalnızca yerel geliştirme için kabul edilebilir. Gerçek sistemde aktarım şifreli olmalı ve erişim yetkilendirilmeli.

## Grafikler ve bulgular

Grafikler `analiz/grafikler.py` ile toplu iş çıktılarından çizildi. Grafiklerin ayrıntılı yorumu ve nasıl ölçüldüğü bölüm 7.5'te.

![Toplu 1](../analiz/cikti/toplu1.png) ![Toplu 2](../analiz/cikti/toplu2.png)

**Şekil 10.1.** Solda Toplu 1 (bölge ve saate göre sıcaklık ve anomali), sağda Toplu 2 (modele göre anomali oranı, sensör başına veri kaybı).

Bulgu 1 (sol): Titreşim anomalileri bölgeye bağlı değil, saate bağlı. Yedi bölgenin hepsinde en çok anomali 21.00'de görülüyor (toplam 1.054 kayıt; saat başına ortanca 384).

Bulgu 2 (sağ): Veri kaybı iki belirgin sensör grubunda toplanıyor ve modelle ilgisi yok. 13'ün katı olan 15 sensör olaylarının %28,7–%30,6'sını, 23'ün katı olan 8 sensör %7,3–%10,1'ini kaybediyor. Kalan 177 sensörde kayıp, ölçümün rastgele dalgalanması (%0,81) düzeyinde.
