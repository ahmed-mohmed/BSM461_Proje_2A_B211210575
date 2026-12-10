# -*- coding: utf-8 -*-
"""BSM 461 TOPLU İŞ HATTI — Şablon 3 (IoT Sensör Telemetrisi ve Anomali).

Grup: B211210575 · Şube: 2A
Akış:
  s3a://ham/iot/ (JSONL)
    → Açık şema ile okuma + Kirli kayıt ayrımı (Z10) + Tekrar temizliği (Z3)
    → S3 Parquet (Z2, Z4) + Delta Lake tablosu (Z7: 2 sürüm, zaman yolculuğu)
    → Boyut tablosu (sensorler.csv) ile Broadcast Join (Z5)
    → Toplu Soru 1 (Bölge/Model günlük desen & anomali) + Toplu Soru 2 (Sensör kayıp/sessizlik)
    → Bölümleme & Çarpıklık Analizi (Z3) + Fiziksel Plan (explain)

Çalıştırma:
  docker compose exec spark spark-submit is/toplu_is.py --sablon iot
  docker compose exec spark spark-submit is/toplu_is.py --sablon iot --mod kiyas-join
  docker compose exec spark spark-submit is/toplu_is.py --sablon iot --mod kiyas-bicim
  docker compose exec spark spark-submit is/toplu_is.py --sablon iot --mod atomik-delta
  docker compose exec spark spark-submit is/toplu_is.py --sablon iot --mod atomik-parquet
"""
import argparse
import csv
import os
import time
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F, types as T

# Açık şema (H2): spark.read.json() şema çıkarımı tüm veriyi fazladan 1 kez tarar.
IOT_SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("sensor_id", T.StringType(), True),
    T.StructField("bolge", T.StringType(), True),
    T.StructField("sicaklik", T.DoubleType(), True),
    T.StructField("nem", T.DoubleType(), True),
    T.StructField("titresim", T.DoubleType(), True),
])

BOYUT_SEMA = T.StructType([
    T.StructField("sensor_id", T.StringType(), False),
    T.StructField("bolge", T.StringType(), False),
    T.StructField("model", T.StringType(), False),
    T.StructField("kurulum_yili", T.IntegerType(), False),
])

HAM_YOL = "s3a://ham/iot/"
BOYUT_YOL = "s3a://ham/boyut/iot/sensorler.csv"
PARQUET_YOL = "s3a://islenmis/iot/"
OZET_S3_YOL = "s3a://islenmis/iot_ozet/"
TABLO_YOL = "s3a://tablolar/iot"
KARANTINA_YOL = "s3a://tablolar/iot_karantina"
CIKTI_DIZIN = "/kit/analiz/cikti"
KANIT_DIZIN = "/kit/kanit"


def dizinleri_hazirla():
    os.makedirs(CIKTI_DIZIN, exist_ok=True)
    os.makedirs(KANIT_DIZIN, exist_ok=True)


def csv_yaz(df, dosya_adi):
    """Küçük toplu özet DataFrame'i analiz için tek CSV dosyasına yazar (pandas gerektirmez)."""
    cols = df.columns
    rows = df.collect()
    hedef = os.path.join(CIKTI_DIZIN, dosya_adi)
    with open(hedef, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for r in rows:
            w.writerow([r[c] for c in cols])
    print(f"  ✓ Özet yazıldı: {hedef} ({len(rows)} satır)")


def olcum_ekle(satirlar):
    yol = os.path.join(CIKTI_DIZIN, "spark_olcumler.csv")
    var_mi = os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if not var_mi:
            w.writerow(["bilesen", "deney", "tekrar", "deger", "birim", "aciklama"])
        w.writerows(satirlar)


def kirli_ve_tekrar_temizle(ham_df):
    """Z10 & Z3: Eksik/boş kayıtları ayırır, karantina nedenini etiketler ve tekrarları temizler."""
    ham_sayi = ham_df.count()

    kusur_ifadesi = (
        F.when(F.col("olay_zamani").isNull(), F.lit("eksik_olay_zamani"))
         .when(F.col("sensor_id").isNull() | (F.trim(F.col("sensor_id")) == ""), F.lit("eksik_sensor_id"))
         .when(F.col("bolge").isNull() | (F.trim(F.col("bolge")) == ""), F.lit("eksik_bolge"))
         .when(F.col("sicaklik").isNull(), F.lit("eksik_sicaklik"))
         .when(F.col("nem").isNull(), F.lit("eksik_nem"))
         .when(F.col("titresim").isNull(), F.lit("eksik_titresim"))
         .otherwise(F.lit(None))
    )

    etiketli = (
        ham_df
        .withColumn("olay_ts", F.to_timestamp("olay_zamani"))
        .withColumn("tarih", F.to_date("olay_ts"))
        .withColumn(
            "hata_nedeni",
            F.when(F.col("olay_ts").isNull() & F.col("olay_zamani").isNotNull(), F.lit("gecersiz_zaman"))
             .otherwise(kusur_ifadesi),
        )
    )

    kirli = etiketli.filter(F.col("hata_nedeni").isNotNull())
    gecerli = etiketli.filter(F.col("hata_nedeni").isNull()).drop("hata_nedeni")

    kirli_ozet = kirli.groupBy("hata_nedeni").count().orderBy(F.desc("count"))
    kirli_toplam = kirli.count()
    gecerli_toplam = gecerli.count()

    # Aynı sensör, aynı olay zamanı ve aynı ölçümler tam tekrardır (üretici aynı satırı iki kez yazar).
    temiz = gecerli.dropDuplicates(["olay_ts", "sensor_id", "sicaklik", "nem", "titresim"])
    temiz_toplam = temiz.count()
    tekrar_toplam = gecerli_toplam - temiz_toplam

    print(f"── Z10 Veri Kalitesi Özeti ─────────────────────────────────────────")
    print(f"  Ham kayıt          : {ham_sayi:,}")
    print(f"  Kirli / eksik kayıt: {kirli_toplam:,} (%{100 * kirli_toplam / max(ham_sayi, 1):.3f})")
    print(f"  Tekrar eden kayıt  : {tekrar_toplam:,} (%{100 * tekrar_toplam / max(ham_sayi, 1):.3f})")
    print(f"  Temiz net kayıt    : {temiz_toplam:,}")
    kirli_ozet.show(truncate=False)

    # Karantina tablosuna yaz (denetlenebilirlik için kirli kayıtlar silinmez, ayrılır).
    kirli.write.format("delta").mode("overwrite").save(KARANTINA_YOL)
    csv_yaz(kirli_ozet, "kirli_ozet.csv")

    olcum_ekle([
        ["Z10", "ham_kayit_sayisi", 1, ham_sayi, "satir", "Ham JSONL toplam satır"],
        ["Z10", "kirli_kayit_sayisi", 1, kirli_toplam, "satir", "Eksik/null alan nedeniyle karantinaya alınan"],
        ["Z10", "tekrar_kayit_sayisi", 1, tekrar_toplam, "satir", "dropDuplicates ile ayıklanan tekrar olay"],
        ["Z10", "temiz_kayit_sayisi", 1, temiz_toplam, "satir", "Analize giren net olay"],
    ])
    return temiz.drop("olay_zamani").withColumnRenamed("olay_ts", "olay_zamani")


def carpiklik_analizi(df):
    """Z3: Aday bölüm anahtarlarının dağılımını ve 8 bölümde en_dolu / ortalama oranını ölçer."""
    print("── Z3 Bölüm Anahtarı & Çarpıklık Analizi (8 bölüm) ─────────────────")
    adaylar = [
        ("bolge", F.col("bolge")),
        ("tarih", F.col("tarih").cast("string")),
        ("sensor_id", F.col("sensor_id")),
        ("tuzlu_bolge", F.concat(F.col("bolge"), F.lit("_"), F.pmod(F.hash("sensor_id"), F.lit(4)))),
    ]
    sonuclar = []
    toplam = df.count()
    for ad, ifade in adaylar:
        dagilim = (
            df.withColumn("_anahtar", ifade)
              .withColumn("_bolum", F.pmod(F.abs(F.hash("_anahtar")), F.lit(8)))
              .groupBy("_bolum")
              .count()
              .collect()
        )
        kovalar = {r["_bolum"]: r["count"] for r in dagilim}
        sayilar = [kovalar.get(i, 0) for i in range(8)]
        ort = toplam / 8.0
        en_dolu = max(sayilar)
        en_bos = min(sayilar)
        oran = en_dolu / ort if ort else 0.0

        en_buyuk_anahtar = (
            df.withColumn("_anahtar", ifade)
              .groupBy("_anahtar")
              .count()
              .orderBy(F.desc("count"))
              .first()
        )
        en_buyuk_pay = 100.0 * en_buyuk_anahtar["count"] / toplam
        print(
            f"  Anahtar={ad:<12} | en büyük anahtar payı=%{en_buyuk_pay:5.2f} | "
            f"8 bölüm: min={en_bos:,}, max={en_dolu:,}, max/ort={oran:.3f}"
        )
        sonuclar.append((ad, round(en_buyuk_pay, 3), en_bos, en_dolu, round(ort, 1), round(oran, 4)))

    with open(os.path.join(CIKTI_DIZIN, "carpiklik_ozet.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["anahtar", "en_buyuk_pay_yuzde", "en_bos_bolum", "en_dolu_bolum", "ortalama_bolum", "max_bolu_ort"])
        w.writerows(sonuclar)


def tam_hat_calistir(spark):
    dizinleri_hazirla()

    # 1. Ham veriyi açık şemayla oku (H2)
    t0 = time.time()
    ham = spark.read.schema(IOT_SEMA).json(HAM_YOL)
    ham_oku_sure = time.time() - t0
    print(f"✓ Ham şema ile okuma hazırlığı: {ham_oku_sure:.2f} s")

    # 2. Temizle ve karantinaya ayır (Z10, Z3)
    temiz = kirli_ve_tekrar_temizle(ham)

    # 3. Parquet yazımı (Z2, Z4) — tarih sütununa göre bölümlenmiş + repartition ile küçük dosya azaltma
    t0 = time.time()
    (
        temiz.repartition("tarih")
             .write.mode("overwrite")
             .option("compression", "zstd")
             .partitionBy("tarih")
             .parquet(PARQUET_YOL)
    )
    parquet_sure = time.time() - t0
    print(f"✓ Parquet (zstd, tarih bölümlü) yazıldı: {PARQUET_YOL} ({parquet_sure:.2f} s)")

    # Sütunsal Parquet'ten okuyarak 1 GB sürücü belleğini zorlamadan devam et
    temiz_pq = spark.read.parquet(PARQUET_YOL)
    temiz_sayi = temiz_pq.count()

    # 4. Z3 Çarpıklık analizi
    carpiklik_analizi(temiz_pq)

    # 5. Z7 Delta Lake: Sürüm 0 (ilk yazma) + Sürüm 1 (ikinci yazma/düzeltme) + Zaman Yolculuğu
    zengin = (
        temiz_pq.withColumn(
            "anomali",
            F.when((F.col("sicaklik") > 40.0) | (F.col("titresim") > 1.0), F.lit(True)).otherwise(F.lit(False)),
        )
        .withColumn("kalibrasyon_notu", F.lit("ham_olcum"))
    )

    t0 = time.time()
    zengin.repartition("tarih").write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO_YOL)
    delta_v0_sure = time.time() - t0

    # Sürüm 1: Arızalı TX-200 grubunun (sensor-098..107) anomali kayıtlarını etiketle (UPDATE -> atomic commit)
    dt = DeltaTable.forPath(spark, TABLO_YOL)
    t0 = time.time()
    dt.update(
        condition=(F.col("anomali") == True) & (F.col("sensor_id").between("sensor-098", "sensor-107")),
        set={"kalibrasyon_notu": F.lit("ariza_grubu_onayli")},
    )
    delta_v1_sure = time.time() - t0

    gecmis_df = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO_YOL}`").select(
        "version", "timestamp", "operation", "operationMetrics"
    )
    print("── Z7 Delta Lake Geçmişi ───────────────────────────────────────────")
    gecmis_df.select("version", "timestamp", "operation").show(truncate=False)

    v0_sayi = spark.read.format("delta").option("versionAsOf", 0).load(TABLO_YOL).filter(
        F.col("kalibrasyon_notu") == "ariza_grubu_onayli"
    ).count()
    v1_sayi = spark.read.format("delta").load(TABLO_YOL).filter(
        F.col("kalibrasyon_notu") == "ariza_grubu_onayli"
    ).count()
    print(f"  Zaman yolculuğu doğrulaması: v0 onaylı={v0_sayi:,} | v1 (güncel) onaylı={v1_sayi:,}")

    csv_yaz(
        gecmis_df.select("version", F.col("timestamp").cast("string"), "operation"),
        "delta_history.csv",
    )
    olcum_ekle([
        ["Z7", "delta_v0_yazma_s", 1, round(delta_v0_sure, 3), "s", "Delta sürüm 0 ilk yazma"],
        ["Z7", "delta_v1_update_s", 1, round(delta_v1_sure, 3), "s", "Delta sürüm 1 atomik update"],
        ["Z7", "delta_v0_onayli_satir", 1, v0_sayi, "satir", "versionAsOf=0 zaman yolculuğu"],
        ["Z7", "delta_v1_onayli_satir", 1, v1_sayi, "satir", "Güncel sürüm 1"],
    ])

    # 6. Z5 Boyut Tablosuyla Broadcast Join ve İki Toplu Soru
    tablo = spark.read.format("delta").load(TABLO_YOL)
    boyut = spark.read.schema(BOYUT_SEMA).option("header", True).csv(BOYUT_YOL)

    birlesik = tablo.join(F.broadcast(boyut).alias("b"), on="sensor_id", how="left").select(
        tablo["*"], F.col("b.model"), F.col("b.kurulum_yili")
    )

    # Toplu Soru 1: Bölge ve modele göre günlük desenler ve anomali sıklığı
    toplu_s1 = (
        birlesik
        .groupBy("tarih", "bolge", "model")
        .agg(
            F.count("*").alias("olcum_sayisi"),
            F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
            F.round(F.avg("nem"), 2).alias("ort_nem"),
            F.round(F.avg("titresim"), 3).alias("ort_titresim"),
            F.sum(F.when(F.col("anomali"), 1).otherwise(0)).alias("anomali_sayisi"),
        )
        .withColumn("anomali_yuzde", F.round(100.0 * F.col("anomali_sayisi") / F.col("olcum_sayisi"), 3))
        .orderBy(F.desc("anomali_yuzde"), "tarih", "bolge")
    )

    print("── Z5 Fiziksel Plan (explain mode='formatted') ─────────────────────")
    plan_str = toplu_s1._jdf.queryExecution().explainString(
        spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
    )
    with open(os.path.join(KANIT_DIZIN, "explain-1.txt"), "w", encoding="utf-8") as f:
        f.write(plan_str)
    print(plan_str[:2500])

    t0 = time.time()
    toplu_s1.show(15, truncate=False)
    s1_sure = time.time() - t0
    print(f"  Toplu Soru 1 süresi: {s1_sure:.2f} s")

    # Toplu Soru 2: Sensör başına veri kaybı / sessizlik ve model bazlı arıza tespiti
    # 14 gün boyunca toplam beklenen pay = temiz_toplam / 200
    beklenen_ort = temiz_sayi / 200.0
    toplu_s2 = (
        birlesik
        .groupBy("sensor_id", "bolge", "model", "kurulum_yili")
        .agg(
            F.count("*").alias("olcum_sayisi"),
            F.sum(F.when(F.col("anomali"), 1).otherwise(0)).alias("anomali_sayisi"),
            F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
        )
        .withColumn("beklenen_olcum", F.lit(round(beklenen_ort, 1)))
        .withColumn("kayip_yuzde", F.round(100.0 * (1.0 - F.col("olcum_sayisi") / F.lit(beklenen_ort)), 2))
        .withColumn("anomali_yuzde", F.round(100.0 * F.col("anomali_sayisi") / F.col("olcum_sayisi"), 3))
        .orderBy(F.desc("anomali_yuzde"), F.desc("kayip_yuzde"))
    )
    print("── Toplu Soru 2: En Anormal & En Çok Kayıp Yaşayan Sensörler ────────")
    toplu_s2.show(20, truncate=False)

    # Saatlik döngü (gün içi sinüs deseni doğrulaması)
    saatlik_desen = (
        birlesik
        .withColumn("tr_saat", (F.hour("olay_zamani") + 3) % 24)
        .groupBy("bolge", "tr_saat")
        .agg(
            F.count("*").alias("olcum_sayisi"),
            F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
            F.round(F.avg("nem"), 2).alias("ort_nem"),
            F.sum(F.when(F.col("anomali"), 1).otherwise(0)).alias("anomali_sayisi"),
        )
        .orderBy("bolge", "tr_saat")
    )

    # S3 özet Parquet (DuckDB & MongoDB servis yükleyici buradan okur)
    toplu_s1.coalesce(1).write.mode("overwrite").parquet(OZET_S3_YOL + "bolge_gunluk/")
    toplu_s2.coalesce(1).write.mode("overwrite").parquet(OZET_S3_YOL + "sensor_saglik/")
    saatlik_desen.coalesce(1).write.mode("overwrite").parquet(OZET_S3_YOL + "saatlik_desen/")

    # Yerel analiz CSV'leri
    csv_yaz(toplu_s1, "toplu_bolge_gunluk.csv")
    csv_yaz(toplu_s2, "toplu_sensor_saglik.csv")
    csv_yaz(saatlik_desen, "toplu_saatlik_desen.csv")


def join_kiyas_calistir(spark):
    """Z5 Performans Kararı: SortMergeJoin (shuffle.partitions=200) vs BroadcastHashJoin (partitions=8) 3x ölçüm."""
    dizinleri_hazirla()
    tablo = spark.read.format("delta").load(TABLO_YOL)
    boyut = spark.read.schema(BOYUT_SEMA).option("header", True).csv(BOYUT_YOL)

    def sorgu_kur(broadcast_kullan):
        b = F.broadcast(boyut) if broadcast_kullan else boyut
        return (
            tablo.filter(F.col("sicaklik") > 25.0)
                 .join(b, on="sensor_id", how="inner")
                 .groupBy(tablo["bolge"], boyut["model"])
                 .agg(
                     F.count("*").alias("adet"),
                     F.avg("sicaklik").alias("ort_sicaklik"),
                     F.sum(F.when(F.col("anomali"), 1).otherwise(0)).alias("anomali_adet"),
                 )
                 .orderBy(F.desc("anomali_adet"))
        )

    # Önce: SortMergeJoin + autoBroadcast kapalı + yüksek shuffle.partitions (200)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.shuffle.partitions", "200")
    q_once = sorgu_kur(False)
    with open(os.path.join(KANIT_DIZIN, "explain-once-sortmerge.txt"), "w", encoding="utf-8") as f:
        f.write(q_once._jdf.queryExecution().explainString(
            spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
        ))

    once_sureler = []
    for i in range(1, 4):
        t0 = time.time()
        q_once.collect()
        s = time.time() - t0
        once_sureler.append(s)
        print(f"  [ÖNCE SortMerge + 200 part] Koşu {i}: {s:.3f} s")

    # Sonra: BroadcastHashJoin + shuffle.partitions=8
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    q_sonra = sorgu_kur(True)
    with open(os.path.join(KANIT_DIZIN, "explain-sonra-broadcast.txt"), "w", encoding="utf-8") as f:
        f.write(q_sonra._jdf.queryExecution().explainString(
            spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
        ))

    sonra_sureler = []
    for i in range(1, 4):
        t0 = time.time()
        q_sonra.collect()
        s = time.time() - t0
        sonra_sureler.append(s)
        print(f"  [SONRA Broadcast + 8 part]  Koşu {i}: {s:.3f} s")

    once_ort = sum(once_sureler) / 3.0
    sonra_ort = sum(sonra_sureler) / 3.0
    hizlanma = once_ort / sonra_ort if sonra_ort else 0.0
    print(f"  Özet: ÖNCE ort={once_ort:.3f} s -> SONRA ort={sonra_ort:.3f} s (x{hizlanma:.2f} hızlanma)")

    satirlar = []
    for i, s in enumerate(once_sureler, 1):
        satirlar.append(["Z5", "join_once_sortmerge_200p", i, round(s, 3), "s", "autoBroadcast=-1, partitions=200"])
    satirlar.append(["Z5", "join_once_ortalama", 3, round(once_ort, 3), "s", "3 koşu ortalaması"])
    for i, s in enumerate(sonra_sureler, 1):
        satirlar.append(["Z5", "join_sonra_broadcast_8p", i, round(s, 3), "s", "broadcast join, partitions=8"])
    satirlar.append(["Z5", "join_sonra_ortalama", 3, round(sonra_ort, 3), "s", "3 koşu ortalaması"])
    olcum_ekle(satirlar)


def bicim_kiyas_calistir(spark):
    """Z2 Dosya Biçimi: JSON vs Parquet (snappy, zstd, gzip) yazma ve sorgulama süresi (3x)."""
    dizinleri_hazirla()
    ham = spark.read.schema(IOT_SEMA).json(HAM_YOL).withColumn("tarih", F.to_date("olay_zamani"))

    kodekler = ["snappy", "zstd", "gzip"]
    for k in kodekler:
        hedef = f"s3a://islenmis/iot_test_{k}/"
        t0 = time.time()
        ham.repartition("tarih").write.mode("overwrite").option("compression", k).partitionBy("tarih").parquet(hedef)
        yaz_s = time.time() - t0
        olcum_ekle([["Z2", f"parquet_{k}_yazma_s", 1, round(yaz_s, 3), "s", f"3M satır {k} Parquet yazma"]])

    # Aynı analitik filtre + gruplama sorgusu: JSON vs Parquet kodekleri (3 tekrar)
    def sorgu_sure(okuyucu_fn, etiket):
        sureler = []
        for i in range(1, 4):
            t0 = time.time()
            df = okuyucu_fn()
            (df.filter(F.col("sicaklik") > 40.0)
               .groupBy("bolge")
               .agg(F.count("*").alias("anomali"), F.avg("titresim").alias("ort_tit"))
               .collect())
            s = time.time() - t0
            sureler.append(s)
            print(f"  [{etiket:<14}] Koşu {i}: {s:.3f} s")
        ort = sum(sureler) / 3.0
        olcum_ekle([
            ["Z2", f"sorgu_{etiket}_r1", 1, round(sureler[0], 3), "s", etiket],
            ["Z2", f"sorgu_{etiket}_r2", 2, round(sureler[1], 3), "s", etiket],
            ["Z2", f"sorgu_{etiket}_r3", 3, round(sureler[2], 3), "s", etiket],
            ["Z2", f"sorgu_{etiket}_ort", 3, round(ort, 3), "s", f"{etiket} 3 koşu ortalaması"],
        ])

    sorgu_sure(lambda: spark.read.schema(IOT_SEMA).json(HAM_YOL), "json")
    for k in kodekler:
        sorgu_sure(lambda k=k: spark.read.parquet(f"s3a://islenmis/iot_test_{k}/"), f"parquet_{k}")


def atomik_test_calistir(spark, tip):
    """Z7 Atomik Yazma Deneyi: 3M satırı 24 parçaya bölerek yavaşça yazar; dışarıdan SIGINT ile kesilir."""
    tablo = "s3a://tablolar/iot_atomik_test"
    parquet_yol = "s3a://islenmis/iot_cirpilmis_test/"
    ham = spark.read.schema(IOT_SEMA).json(HAM_YOL).withColumn("tarih", F.to_date("olay_zamani")).repartition(24)

    if tip == "delta":
        # İlk temiz sürümü (v0) oluştur
        ham.limit(10000).write.format("delta").mode("overwrite").save(tablo)
        print("V0 HAZIR (10.000 satır). Şimdi 3M satırlık V1 overwrite başlıyor — yarıda kesin (SIGINT)...", flush=True)
        ham.write.format("delta").mode("overwrite").save(tablo)
        print("TAMAMLANDI (kesilmedi)", flush=True)
    elif tip == "parquet":
        print("Çıplak Parquet overwrite başlıyor — yarıda kesin (SIGINT)...", flush=True)
        ham.write.mode("overwrite").parquet(parquet_yol)
        print("TAMAMLANDI (kesilmedi)", flush=True)
    else:
        d_ana = spark.read.format("delta").load(TABLO_YOL).count()
        print(f"DELTA_ANA_SAGLAM: {d_ana:,} satır")
        try:
            d_test = spark.read.format("delta").load(tablo).count()
            print(f"DELTA_ATOMIK_TEST_SAGLAM: {d_test:,} satır (v0 korundu)")
        except Exception as e:
            print(f"DELTA_ATOMIK_TEST_HATA: {e}")
        try:
            p_test = spark.read.parquet(parquet_yol).count()
            print(f"PARQUET_CIRPILMIS_DURUM: {p_test:,} satır (_SUCCESS yok veya eksik yazım)")
        except Exception as e:
            print(f"PARQUET_CIRPILMIS_HATA: {type(e).__name__}: {str(e)[:240]}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sablon", default="iot", choices=["iot"])
    ap.add_argument(
        "--mod",
        default="tam",
        choices=["tam", "kiyas-join", "kiyas-bicim", "atomik-delta", "atomik-parquet", "atomik-kontrol"],
    )
    ap.add_argument("--ui-bekle", type=int, default=0, help="Spark UI incelemesi için bitişte bekleme (sn)")
    args = ap.parse_args()

    spark = SparkSession.builder.appName(f"toplu-{args.sablon}-{args.mod}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    if args.mod == "tam":
        tam_hat_calistir(spark)
    elif args.mod == "kiyas-join":
        join_kiyas_calistir(spark)
    elif args.mod == "kiyas-bicim":
        bicim_kiyas_calistir(spark)
    elif args.mod == "atomik-delta":
        atomik_test_calistir(spark, "delta")
    elif args.mod == "atomik-parquet":
        atomik_test_calistir(spark, "parquet")
    elif args.mod == "atomik-kontrol":
        atomik_test_calistir(spark, "kontrol")

    if args.ui_bekle > 0:
        print(f"Spark UI incelemesi için {args.ui_bekle} sn bekleniyor (http://localhost:4040)...", flush=True)
        time.sleep(args.ui_bekle)

    spark.stop()
