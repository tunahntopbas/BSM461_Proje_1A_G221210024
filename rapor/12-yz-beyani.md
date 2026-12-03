# 12. Yapay zekâ kullanım beyanı

Yönergenin 10. bölümüne göre kod ve rapor metni için yapay zekâ kullanmak serbest, beyan zorunlu. Kullandığımız araç: **Claude Code** (Anthropic). Bilgisayarımızda terminalde ve masaüstü uygulamasında çalıştı; komutları bizim makinemizde çalıştırdı.

**Tablo 12.1.** Hangi adımda, ne kadar kullandık

| Adım | Yapay zekânın yaptığı | Bizim yaptığımız |
|---|---|---|
| Kit kurulumu, senaryo kartı | Kurulum hatasının düzeltilmesi (S3 sağlık denetiminde IPv4 sorunu) | Kiti kurduk, `dogrula.sh --tam` ve `senaryo.py --grup G221210024` çalıştırdık |
| Toplu iş (`is/toplu_is.py`) | Kodun büyük kısmı | Temizleme kuralı, join türü ve sıkıştırma seçimi; ölçümlerle karşılaştırdık |
| Akış işi (`is/akis_iskelet.py`) | Kitteki iskeletin boş kısımları, upsert yazıcısı | Pencere, watermark, tetik ve checkpoint yeri; deneylerle seçtik |
| Servis deposu ve pano (`servis/`, `grafana/`) | Şema, görünümler, pano tanımı | Erişim desenine göre TimescaleDB seçimi, pgbench ölçümü |
| Deney ve ölçüm betikleri (`analiz/`) | Betiklerin neredeyse tamamı | Deneyleri kendi bilgisayarımızda koşturduk; çıktılar `kanit/` klasöründe |
| Rapor metni | Bölümlerin ilk taslakları | Taslakları okuyup düzelttik |
| Sunum | Slayt taslağı ve konuşma notları | Bölüşüm, anlatım, prova |

Kabaca: kodun ve betiklerin büyük kısmı ile rapor metninin ilk taslağı yapay zekâya ait. Kararların gerekçesi ölçümlerimize dayanıyor ve sunumda bunları biz savunuyoruz.

**Sayıların denetimi.** Raporda geçen her ölçüm `kanit/olcumler.csv` dosyasında, ölçümü üreten betik ve ham çıktıyla birlikte. `analiz/sayi_kontrol.py` raporun 2–11. bölümlerindeki her sayıyı bu dosyaya karşı denetliyor; ölçüm tablosunda karşılığı olmayan sayı bırakmadık.

**Yapay zekânın yanıldığı bir yer.** Uyarı gecikmesi 30 sn'yi aşınca ilk öneri tetiği 10 sn'den 5 sn'ye indirmekti. Denedik, en kötü gecikme yalnızca 29,9 sn'den 29,3 sn'ye indi. Spark'ın ilerleme raporuna bakınca asıl nedenin checkpoint'in S3'e yazılması olduğunu gördük (bölüm 8.3).
