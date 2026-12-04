# 4. Ölçek (Z1)

## Girdi değerleri

| Değer | Sayı | Birim | Kaynak |
|---|---|---|---|
| Ortalama hız | 2.000 | olay/s | senaryo kartı (`kanit/senaryo.txt`) |
| Tepe yük çarpanı | 2 | × ortalama | senaryo kartı ("en yoğun saatte ortalamanın 2 katı") |
| Saklama süresi | 1.095 | gün | senaryo kartı |
| Olay başına bayt (JSON değeri) | 142,58 | bayt | ölçüm, `olcumler.csv` satırı `olay_deger_bayt_ortalama` (1934 Kafka mesajı) |
| Olay başına bayt (JSONL dosyasında, satır sonu dahil) | 143,57 | bayt | ölçüm, `olcumler.csv` satırı `toplu_dosya_bayt_satir_basi` (200.000 satır) |
| Mesaj anahtarı (`sensor_id`) | 10 | bayt | ölçüm, `olcumler.csv` satırı `olay_anahtar_bayt_ortalama` |
| Bir günün saniye sayısı | 86.400 | s | sabit |

Hesaplarda 142,58 bayt kullanıldı. Kafka'nın kayıt başlığı, anahtar ve sıkıştırma etkisi bu sayıya dahil değil. Kafka'nın diskte kapladığı yeri ayrıca ölçmedik: Kafka'da olaylar 7 gün tutuluyor (`retention.ms`), 1095 günlük saklama S3'te. Disk hesabını belirleyen S3 tarafı.

## Ham veri hacmi (ortalama hızla)

| Büyüklük | Hesap | Sonuç |
|---|---|---|
| Saniyelik veri | 2.000 olay/s × 142,58 bayt | 285.160 bayt/s ≈ 285,2 KB/s ≈ 2,28 Mbit/s |
| Günlük olay sayısı | 2.000 × 86.400 | 172,8 milyon olay/gün |
| Günlük ham veri | 285.160 bayt/s × 86.400 s | 24,64 GB/gün |
| 1095 günlük ham veri | 24,64 GB/gün × 1.095 gün | 26,98 TB |

(GB = 10⁹ bayt, TB = 10¹² bayt. Hepsi hesap; girdileri yukarıdaki tabloda.)

## Parquet'te ne olur?

Bölüm 5.1'de aynı 3.000.000 satırı farklı biçimlerde yazıp ölçtük (`z2_codec_*`). Ölçülen küçülme oranlarıyla 1095 günlük 26,98 TB ham JSON; sıkıştırmasız Parquet'te 3,74 TB (7,22 kat), snappy ile 2,79 TB (9,68), gzip ile 2,29 TB (11,77), zstd ile 2,23 TB (12,12) eder (hesap). Günlük hacim zstd ile 24,64 GB'tan 2,03 GB'a iniyor; bu da 245 GB'lık diskimizde yaklaşık 120 gün demek. Yani 3 yıl sıkıştırılmış hâlde de tek makineye sığmıyor.

## Ortalama mı, tepe mi?

İkisi farklı yerlerde kullanılıyor:
- Depolama ortalama hızla hesaplanır. Tepe yük günde bir saat sürüyor; diski günün toplamı doldurur. Bu yüzden 26,98 TB ortalamadan geliyor.
- İşleme kapasitesi (Kafka bölüm sayısı, akış işinin saniyede işleyebileceği olay, ağ) tepe yüke göre seçilir. Akış sorusunun cevabı 30 sn içinde çıkmalı. En yoğun saatte sistem geri kalırsa uyarı tam da en çok olay olan anda gecikir.

| Büyüklük | Ortalama | Tepe (×2) |
|---|---|---|
| Olay/s | 2.000 | 4.000 |
| Veri hızı | 285,2 KB/s (2,28 Mbit/s) | 570,3 KB/s (4,56 Mbit/s) |

Not: Kitin üreticisi `iot` şablonunda olayları günün saatlerine eşit dağıtıyor (`SAAT_AGIRLIK["iot"] = [1] * 24`). Tepe yükü bu yüzden `--hiz` ile ayrı bir deneyde kendimiz oluşturduk (bölüm 11).

## Tek makine mi, dağıtık mı?

- Depolama: 1095 günde 26,98 TB ham JSON birikiyor. Bizim makinenin diski 245 GB (`df -H /`, 17.11.2026). Bu kadar disk ham verinin yaklaşık 10 gününü tutar (245 GB ÷ 24,64 GB/gün ≈ 9,9 gün). Ölçtüğümüz en iyi sıkıştırma (zstd'li Parquet, 12,12 kat) ile bile 3 yıl 2,23 TB ediyor ve 245 GB'a sığmıyor; bunun için 110 katın üstünde bir sıkıştırma gerekirdi. Bu yüzden ham veri için dağıtık nesne deposu (S3 uyumlu) gerekli. Bizde akış olaylarını S3'e yazan bir toplama işi yok; bu hesap üretimde eklenmesi gereken o iş için (Tablo 3.3).
- Akış: Ortalama 285 KB/s, tepe 570 KB/s veri hızı küçük bir hız. Tepe yük deneyinde (bölüm 11) akış işi 8.000 olay/s istenen hızda kayıpsız çalıştı (sayıma girmeyen olay 0). Checkpoint yerel diskteyken ortalama işleme hızı 15.752 olay/s ölçüldü. Yani bu hız tek makinede işleniyor. Ama tek makine olsa bile dayanıklılık için Kafka'nın en az 3 düğümde kopyalanması gerekiyor (kitte tek düğüm, tek kopya). Yani dağıtıklık burada hızdan çok kopyalama gereği.

## İlk hangi bileşen tıkanır?

Tepe yük deneyinde (bölüm 11) ilk tıkanan şey hız değil, uyarı gecikmesi oldu:
- Checkpoint S3'teyken uyarı gecikmesinin üst sınırı 2.000 olay/s'de 37,5 sn'ye çıktı (sınır 30 sn). Yerel diskte 8.000 olay/s'de en fazla 16,1 sn (bölüm 8.3).
- Akış ve toplu iş aynı 8 çekirdeği paylaşınca akış yığınları ortalama 3,0 sn'den 13,8 sn'ye çıktı; bellek taşmadı (en fazla 4,02 GiB, OOM 0).
- Üretici tek Python süreci ve istenen hıza tam yetişmiyor: 8.000 olay/s istendiğinde ~7.780 olay/s, 20.000 istendiğinde ~18.000 olay/s gönderdi (bölüm 8.2). Üst sınırını ölçmedik. Kafka tarafında ölçtüğümüz hızlarda tıkanma görmedik.

## 10x ve 100x

| Ölçek | Ortalama olay/s | Tepe olay/s | Ortalama veri hızı | Tepe veri hızı | Günlük ham veri | 1095 günlük ham veri |
|---|---|---|---|---|---|---|
| 1x (kart) | 2.000 | 4.000 | 285,2 KB/s | 570,3 KB/s | 24,64 GB | 26,98 TB |
| 10x | 20.000 | 40.000 | 2,85 MB/s | 5,70 MB/s | 246,4 GB | 269,8 TB |
| 100x | 200.000 | 400.000 | 28,5 MB/s | 57,0 MB/s | 2,46 TB | 2,70 PB |

(Hepsi hesap: olay/s × 142,58 bayt; günlük için × 86.400; toplam için × 1.095. MB = 10⁶ bayt, PB = 10¹⁵ bayt.)

Ölçek büyüyünce ne değişir?
- 10x'te: Tepe 40.000 olay/s. Tek düğümlü Kafka'mızın aldığını gösterdiğimiz hız en az 18.000 olay/s (bölüm 8.1); 40.000 için bunu ayrıca göstermedik. Kafka birden çok broker'a, bölüm sayısı da tepe hıza göre yeniden hesaplanmalı. Akış işinin tek makinede ölçtüğümüz en yüksek ortalama hızı 15.752 olay/s, yani 10x'in tepesi tek makinenin ölçtüğümüz kapasitesinin üstünde. Akış işi birden çok yürütücüye dağıtılmalı. Üretici de tek süreç olarak yetmez: tek üretici sürecinde ölçtüğümüz en yüksek hız ~18.000 olay/s (bölüm 8.2).
- 100x'te: 3 yılda petabayt düzeyine çıkılıyor. Ham JSON'u saklamak yerine sıkıştırılmış Parquet/Delta'ya geçmek ve eski veriyi daha ucuz depolama sınıfına taşımak zorunlu hale gelir. Akış işi çok düğümlü bir kümeye dağıtılmalı.
