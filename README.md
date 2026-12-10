# BSM 461 Büyük Veriye Giriş — Dönem Projesi (`BSM461_Proje_2A_B211210575`)

- **Öğrenci / Grup Kodu:** `B211210575` — Ahmed Fouad Farouk Mohamed
- **Şube:** `2. Öğretim A` (`2A`)
- **Seçilen Şablon:** `Şablon 3 — IoT Sensör Telemetrisi ve Anomali (iot)`
- **Ders:** BSM 461 Büyük Veriye Giriş · 2026-2027 Güz · Dr. Öğr. Üyesi Sümeyye Kaynak (Sakarya Üniversitesi)

---

## 1. Başlangıç Kitinden Farklar (Yapılan Değişiklikler)

Proje `sumeyyekaynak/bsm461-proje-kit` deposundan türetilmiştir:

| Dosya | Değişiklik Özeti |
|---|---|
| `docker-compose.yml` | `araclar` servisine canlı pano (`analiz/pano.py`) için `8501:8501` portu eklendi; SeaweedFS `s3` sağlık denetimi IPv4 uyumu için `127.0.0.1:9333` olarak güncellendi. |
| `is/toplu_is.py` | Açık şema (`IOT_SEMA`), kirli kayıt karantinası (`s3a://tablolar/iot_karantina`), tekrar temizliği, Zstd Parquet, Delta Lake 2 sürüm + zaman yolculuğu, Broadcast Join (`sensorler.csv`), 2 toplu soru, Z3 çarpıklık ölçümü ve deney kipleri (`--mod`) eklendi. |
| `is/akis_iskelet.py` | Kafka `sensorler` (8 bölüm), tekrar temizliği (`dropDuplicates`), iki akış sorgusu (5s anomali uyarısı + sensör sağlık sayımı), yapılandırılabilir `--watermark`, S3 append + checkpoint ve MongoDB/Pano HTTP alıcısı eklendi. |
| `is/servis_yukle.py` | MongoDB (`bsm461_iot`) koleksiyonları, indeks tasarımı, toplu özet yükleme ve 1000 sorguluk p50/p95/p99 gecikme ölçümü eklendi. |
| `analiz/pano.py` | `http://localhost:8501` üzerinde çalışan gerçek zamanlı IoT panosu ve Spark akış HTTP alıcısı eklendi. |
| `analiz/olcum_kosucu.py` | S3 boyut/dosya sayısı ve tüm deney sonuçlarını `kanit/olcumler.csv` dosyasında derler. |
| `analiz/grafikler.py` | Toplu soru ve veri kalitesi bulgularının grafiklerini `kanit/` altına çizer. |

---

## 2. Sıfırdan Çalıştırma Adımları

Ön koşullar: Docker Desktop (en az **5 GB** RAM ayrılmış; WSL2/Linux) ve bu deponun kök dizini (`docker-compose.yml` ile aynı klasör).

### Adım 1 — Altyapıyı ve MongoDB Servis Deposunu Başlatın

```powershell
docker compose --profile servis up -d
```

Ortamı doğrulayın (PowerShell):

```powershell
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```

*(Linux / Git Bash için: `./dogrula.sh --tam`)*

### Adım 2 — Senaryo Kartını Alın

```powershell
docker compose exec araclar python araclar/senaryo.py --grup B211210575 --sablon iot
```

### Adım 3 — Toplu Veriyi Üretin (S3 Ham Kova — 3.000.000 Olay, 14 Gün)

> Ham veri boyutundan dolayı depoda tutulmaz; aynı `--grup B211210575` kodu her seferinde birebir aynı veriyi üretir.

```powershell
docker compose exec araclar python araclar/uretici.py --grup B211210575 --sablon iot --toplu 3000000 --gun 14
```

### Adım 4 — Toplu İşi Çalıştırın (Parquet, Delta Lake, Join, Çarpıklık)

```powershell
docker compose exec spark spark-submit is/toplu_is.py --sablon iot
```

İsteğe bağlı kıyas deneyleri (Join stratejisi ve JSON/Parquet kodek ölçümleri):

```powershell
docker compose exec spark spark-submit is/toplu_is.py --sablon iot --mod kiyas-join
docker compose exec spark spark-submit is/toplu_is.py --sablon iot --mod kiyas-bicim
```

### Adım 5 — Servis Deposunu (MongoDB) Doldurun ve p99 Ölçün

```powershell
docker compose exec araclar python is/servis_yukle.py
```

### Adım 6 — Canlı Panoyu Başlatın (Z9)

Ayrı bir terminalde:

```powershell
docker compose exec araclar python analiz/pano.py
```

Tarayıcıdan açın: `http://localhost:8501`

### Adım 7 — Kafka Konusunu Tasarlayın (8 Bölüm) ve Akış Hattını Başlatın (Z8)

Varsayılan 3 bölümlü konu yerine 8 bölümlü konuyu oluşturun:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic sensorler
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic sensorler --partitions 8 --replication-factor 1
```

İki ayrı terminalde akış üreticisini ve Spark akış işini çalıştırın:

```powershell
# Terminal A — Spark Structured Streaming (2 dakika watermark, S3 + MongoDB çıktı)
docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot --cikti hepsi --watermark "2 minutes"

# Terminal B — IoT Olay Üreticisi (200 olay/sn senaryo hızı)
docker compose exec araclar python araclar/uretici.py --grup B211210575 --sablon iot --hiz 200
```

Spark UI (`is` çalışırken): `http://localhost:4040`

### Adım 8 — Ölçümleri Derleyin ve Grafikleri Çizin

```powershell
docker compose exec araclar python analiz/olcum_kosucu.py
python analiz/grafikler.py
```

### Temizleme

```powershell
docker compose --profile servis down       # Durdur (veri kalır)
docker compose --profile servis down -v    # Her şeyi ve birimleri sil
```
