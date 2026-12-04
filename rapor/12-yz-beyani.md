# 12. Yapay zekâ kullanım beyanı

Yönergenin 10. bölümüne göre kod ve rapor metni için yapay zekâ kullanmak serbest, beyan zorunlu. Kullandığımız araç: **Claude** (Anthropic). Hata ayıklama, bazı yardımcı betikler ve metin düzenleme süreçlerinde destek aracı olarak kullanıldı.

**Tablo 12.1.** Hangi adımda, nasıl yararlandık

| Adım | Yapay zekâ desteği | Bizim yaptığımız |
|---|---|---|
| Kit kurulumu, senaryo kartı | S3 sağlık denetimindeki IPv4 hatasının teşhisi | Kiti kurduk, `dogrula.sh --tam` ve `senaryo.py --grup G221210024` çalıştırdık |
| Toplu iş (`is/toplu_is.py`) | Bazı PySpark dönüşümlerinde kod önerileri | Temizleme kuralları, join ve sıkıştırma seçimi; kodlama ve ölçümler |
| Akış işi (`is/akis_iskelet.py`) | JDBC upsert yazımında sözdizimi desteği | Pencere, watermark, tetik ve checkpoint kararları; geliştirme ve deneyler |
| Servis ve pano (`servis/`, `grafana/`) | SQL görünüm ve pano JSON şablonunda yardım | TimescaleDB seçimi, veri modeli, pgbench ölçümü ve pano kurulumu |
| Ölçüm betikleri (`analiz/`) | Bazı kabuk betiklerinde ve grafik kodlarında destek | Deneylerin kurgulanması, çalıştırılması ve `kanit/` doğrulaması |
| Rapor metni | İfade düzenleme ve yazım denetimi | Bölümlerin yazımı ve teknik değerlendirmeler |

Yapay zekâ yalnızca hata ayıklama, yardımcı betikler ve metin düzenlemede destek aracı olarak kullanıldı. Mimari kararlar, deneyler ve ölçümler grubumuza aittir.

**Sayıların denetimi.** Raporda geçen her ölçüm `kanit/olcumler.csv` dosyasında, ölçümü üreten betik ve ham çıktıyla birlikte. `analiz/sayi_kontrol.py` raporun 2–11. bölümlerindeki her sayıyı bu dosyaya karşı denetliyor; ölçüm tablosunda karşılığı olmayan sayı bırakmadık.

**Yapay zekânın yanıldığı bir yer.** Uyarı gecikmesi 30 sn'yi aşınca ilk öneri tetiği 10 sn'den 5 sn'ye indirmekti. Denedik, en kötü gecikme yalnızca 29,9 sn'den 29,3 sn'ye indi. Spark'ın ilerleme raporuna bakınca asıl nedenin checkpoint'in S3'e yazılması olduğunu gördük (bölüm 8.3).
