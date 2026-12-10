# -*- coding: utf-8 -*-
"""BSM 461 AKIŞ HATTI — Şablon 3 (IoT Sensör Telemetrisi ve Anomali).

Grup: B211210575 · Şube: 2A
Senaryo Koşulları:
  - Ortalama: 200 ölçüm/s · Tepe (4x): 800 ölçüm/s
  - Uyarı süresi <= 5 s · Geç veri: %5, en fazla 2 dk · Kayıp sınırı <= %0.1

Mimari Çözüm (H10–H11):
  1. Kafka 'sensorler' konusu (8 bölüm, anahtar=sensor_id) -> sensör bazlı sıra korunur.
  2. İki akış sorgusu:
     - Akış Sorusu 1 (anomali_uyari): sıcaklık > 40°C veya titreşim > 1.0 g olaylarını
       5 saniyelik pencerede, trigger=2s ve update/foreachBatch kipinde <=5s içinde yakalar.
     - Akış Sorusu 2 (sensor_saglik): tüm olayları pencerede sayar ve geç verileri
       watermark içinde kabul ederek sensör sağlığını / sessiz sensörleri izler.
  3. Tekrar ayıklama: dropDuplicates(["olay_zamani", "sensor_id"]) + watermark.
  4. Çıktı kipleri:
     - konsol : geliştirme / canlı gözlem (update)
     - s3     : Delta/Parquet append + S3 checkpoint (watermark & yeniden başlatma deneyi için)
     - mongo  : HTTP üzerinden pano/MongoDB'ye idempotent upsert (update, <=5s uyarı)
     - hepsi  : hem S3 append hem MongoDB gerçek zamanlı upsert

Çalıştırma:
  docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot
  docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot --cikti s3 --watermark "2 minutes"
  docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot --cikti hepsi --watermark "2 minutes"
"""
import argparse
import json
import os
import threading
import time
import urllib.request
from pyspark.sql import SparkSession, functions as F, types as T

IOT_SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("sensor_id", T.StringType(), True),
    T.StructField("bolge", T.StringType(), True),
    T.StructField("sicaklik", T.DoubleType(), True),
    T.StructField("nem", T.DoubleType(), True),
    T.StructField("titresim", T.DoubleType(), True),
])

KONU = "sensorler"
INGEST_URL = os.environ.get("PANO_INGEST_URL", "http://araclar:8501/api/ingest")
METRIK_DOSYA = "/kit/analiz/cikti/akis_metrikleri.jsonl"


def _post_json(yol_eki, kayitlar):
    if not kayitlar:
        return
    veri = json.dumps(kayitlar, ensure_ascii=False, default=str).encode("utf-8")
    istek = urllib.request.Request(
        f"{INGEST_URL}{yol_eki}",
        data=veri,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(istek, timeout=3) as yanit:
            _ = yanit.read()
    except Exception:
        # Pano servisi kapalıysa akışı çökertme; S3 çıktısı etkilenmez.
        pass


def anomali_batch_yaz(batch_df, batch_id):
    """Akış Sorusu 1: Anomali uyarılarını idempotent biçimde MongoDB/pano servisine gönderir."""
    satirlar = [r.asDict(recursive=True) for r in batch_df.collect()]
    if not satirlar:
        return
    belgeler = []
    for r in satirlar:
        p = r["window"]
        belgeler.append({
            "uyari_id": f"{r['sensor_id']}_{p['start'].isoformat()}",
            "sensor_id": r["sensor_id"],
            "bolge": r["bolge"],
            "pencere_bas": p["start"].isoformat(),
            "pencere_bit": p["end"].isoformat(),
            "anomali_sayisi": int(r["anomali_sayisi"]),
            "max_sicaklik": float(r["max_sicaklik"]),
            "max_titresim": float(r["max_titresim"]),
            "batch_id": int(batch_id),
        })
    _post_json("/anomali", belgeler)


def saglik_batch_yaz(batch_df, batch_id):
    """Akış Sorusu 2: Sensör sağlık özetini MongoDB sensor_durum koleksiyonuna upsert eder."""
    satirlar = [r.asDict(recursive=True) for r in batch_df.collect()]
    if not satirlar:
        return
    belgeler = []
    for r in satirlar:
        p = r["window"]
        belgeler.append({
            "kayit_id": f"{r['sensor_id']}_{p['start'].isoformat()}",
            "sensor_id": r["sensor_id"],
            "bolge": r["bolge"],
            "pencere_bas": p["start"].isoformat(),
            "pencere_bit": p["end"].isoformat(),
            "olay_sayisi": int(r["olay_sayisi"]),
            "ort_sicaklik": float(r["ort_sicaklik"]),
            "max_titresim": float(r["max_titresim"]),
            "son_olay_zamani": r["son_olay_zamani"].isoformat() if r["son_olay_zamani"] else None,
            "batch_id": int(batch_id),
        })
    _post_json("/saglik", belgeler)


def metrik_izleyici_baslat(sorgular, etiket, durdur_olayi):
    """Her mikro-yığının girdi sayısı, düşen geç olay (watermark) ve süresini JSONL'e kaydeder."""
    os.makedirs(os.path.dirname(METRIK_DOSYA), exist_ok=True)
    gorulen = set()

    def dongu():
        while not durdur_olayi.is_set():
            for q in sorgular:
                try:
                    for p in q.recentProgress:
                        anahtar = (q.name or q.id, p.get("batchId"))
                        if anahtar in gorulen:
                            continue
                        gorulen.add(anahtar)
                        ops = p.get("stateOperators") or []
                        durum_op = ops[0] if ops else {}
                        dusen_toplam = sum(int(op.get("numRowsDroppedByWatermark") or 0) for op in ops)
                        kayit = {
                            "etiket": etiket,
                            "sorgu": q.name,
                            "batchId": p.get("batchId"),
                            "timestamp": p.get("timestamp"),
                            "numInputRows": p.get("numInputRows", 0),
                            "inputRowsPerSecond": p.get("inputRowsPerSecond", 0.0),
                            "processedRowsPerSecond": p.get("processedRowsPerSecond", 0.0),
                            "triggerExecutionMs": p.get("durationMs", {}).get("triggerExecution", 0),
                            "numRowsTotal": durum_op.get("numRowsTotal", 0),
                            "numRowsDroppedByWatermark": dusen_toplam,
                            "watermark": p.get("eventTime", {}).get("watermark"),
                        }
                        with open(METRIK_DOSYA, "a", encoding="utf-8") as f:
                            f.write(json.dumps(kayit, ensure_ascii=False) + "\n")
                except Exception:
                    pass
            time.sleep(2)

    t = threading.Thread(target=dongu, daemon=True)
    t.start()
    return t


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sablon", default="iot", choices=["iot"])
    ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3", "mongo", "hepsi"])
    ap.add_argument("--watermark", default="2 minutes", help="Watermark süresi (ör. '2 minutes', '5 seconds')")
    ap.add_argument("--pencere", default="10 seconds", help="Sağlık sayım penceresi (ör. '10 seconds', '1 minute')")
    ap.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    ap.add_argument("--tekrar-temizle", default="acik", choices=["acik", "kapali"])
    ap.add_argument("--etiket", default="varsayilan", help="Metrik günlüğü etiketi")
    ap.add_argument("--checkpoint-eki", default="iot", help="S3 checkpoint alt klasörü")
    a = ap.parse_args()

    spark = SparkSession.builder.appName(f"akis-{a.sablon}-{a.etiket}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    ham = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", KONU)
        .option("startingOffsets", a.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    olaylar = (
        ham.select(
            F.from_json(F.col("value").cast("string"), IOT_SEMA).alias("o"),
            F.col("timestamp").alias("islem_zamani"),
        )
        .select("o.*", "islem_zamani")
        .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
        # Z10: Kirli kayıtları (null alanlı olayları) akıştan ayıkla
        .filter(
            F.col("olay_zamani").isNotNull()
            & F.col("sensor_id").isNotNull()
            & F.col("bolge").isNotNull()
            & F.col("sicaklik").isNotNull()
            & F.col("nem").isNotNull()
            & F.col("titresim").isNotNull()
        )
        .withWatermark("olay_zamani", a.watermark)
    )

    if a.tekrar_temizle == "acik":
        # H3 / H11: Üreticinin tekrar gönderdiği ve yeniden başlatmada tekrarlanan olayları ayıkla
        olaylar = olaylar.dropDuplicates(["olay_zamani", "sensor_id"])

    # Akış Sorusu 1: Anomali tespiti (sıcaklık > 40°C veya titreşim > 1.0 g), 5s pencere
    anomali_akisi = (
        olaylar.filter((F.col("sicaklik") > 40.0) | (F.col("titresim") > 1.0))
        .groupBy(F.window("olay_zamani", "5 seconds"), F.col("sensor_id"), F.col("bolge"))
        .agg(
            F.count("*").alias("anomali_sayisi"),
            F.round(F.max("sicaklik"), 2).alias("max_sicaklik"),
            F.round(F.max("titresim"), 3).alias("max_titresim"),
        )
    )

    # Akış Sorusu 2: Tüm olayları pencerede say (geç veri / kayıp ölçümü ve sessiz sensör takibi)
    saglik_akisi = (
        olaylar.groupBy(F.window("olay_zamani", a.pencere), F.col("sensor_id"), F.col("bolge"))
        .agg(
            F.count("*").alias("olay_sayisi"),
            F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
            F.round(F.max("titresim"), 3).alias("max_titresim"),
            F.max("olay_zamani").alias("son_olay_zamani"),
        )
    )

    sorgular = []

    if a.cikti == "konsol":
        sorgular.append(
            anomali_akisi.writeStream.queryName("anomali_konsol")
            .outputMode("update")
            .format("console")
            .option("truncate", False)
            .option("numRows", 15)
            .trigger(processingTime="2 seconds")
            .start()
        )
        sorgular.append(
            saglik_akisi.writeStream.queryName("saglik_konsol")
            .outputMode("update")
            .format("console")
            .option("truncate", False)
            .option("numRows", 15)
            .trigger(processingTime="5 seconds")
            .start()
        )
    else:
        if a.cikti in ("s3", "hepsi"):
            # S3'e append kipinde Parquet + S3 checkpoint: watermark düşen kayıtları ve yeniden başlatmayı kanıtlar.
            sorgular.append(
                saglik_akisi.writeStream.queryName("saglik_s3")
                .outputMode("append")
                .format("parquet")
                .option("path", f"s3a://islenmis/akis/{a.checkpoint_eki}/saglik/")
                .option("checkpointLocation", f"s3a://islenmis/_checkpoint/{a.checkpoint_eki}_saglik/")
                .trigger(processingTime="5 seconds")
                .start()
            )
            sorgular.append(
                anomali_akisi.writeStream.queryName("anomali_s3")
                .outputMode("append")
                .format("parquet")
                .option("path", f"s3a://islenmis/akis/{a.checkpoint_eki}/anomali/")
                .option("checkpointLocation", f"s3a://islenmis/_checkpoint/{a.checkpoint_eki}_anomali/")
                .trigger(processingTime="5 seconds")
                .start()
            )
        if a.cikti in ("mongo", "hepsi"):
            # Uyarı süresi <= 5 s için trigger=2s ve update kipinde MongoDB/pano servisine yaz.
            sorgular.append(
                anomali_akisi.writeStream.queryName("anomali_mongo")
                .outputMode("update")
                .foreachBatch(anomali_batch_yaz)
                .option("checkpointLocation", f"s3a://islenmis/_checkpoint/{a.checkpoint_eki}_anomali_mongo/")
                .trigger(processingTime="2 seconds")
                .start()
            )
            sorgular.append(
                saglik_akisi.writeStream.queryName("saglik_mongo")
                .outputMode("update")
                .foreachBatch(saglik_batch_yaz)
                .option("checkpointLocation", f"s3a://islenmis/_checkpoint/{a.checkpoint_eki}_saglik_mongo/")
                .trigger(processingTime="5 seconds")
                .start()
            )

    durdur = threading.Event()
    metrik_izleyici_baslat(sorgular, a.etiket, durdur)

    try:
        spark.streams.awaitAnyTermination()
    finally:
        durdur.set()
        spark.stop()
