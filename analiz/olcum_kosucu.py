# -*- coding: utf-8 -*-
"""Z2, Z4, Z6, Z8, Z10 ÖLÇÜM DERLEYİCİSİ — S3 boyut/dosya sayımı ve kanit/olcumler.csv üretimi.

Çalıştırma (araclar kapsayıcısında, toplu ve akış testleri tamamlandıktan sonra):
  docker compose exec araclar python analiz/olcum_kosucu.py
"""
import csv
import json
import os
import sys
import time

sys.path.insert(0, "/kit/araclar")
import duckdb
from ortak import s3

KANIT = "/kit/kanit"
CIKTI = "/kit/analiz/cikti"


def s3_prefix_ozet(istemci, kova, onek):
    say = 0
    boyut = 0
    sayfalayici = istemci.get_paginator("list_objects_v2")
    for sayfa in sayfalayici.paginate(Bucket=kova, Prefix=onek):
        for o in sayfa.get("Contents", []):
            if o["Key"].endswith((".jsonl", ".parquet")) and not o["Key"].endswith("_SUCCESS"):
                say += 1
                boyut += o["Size"]
    return say, boyut


def duckdb_baglan():
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        "SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';"
        "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1';"
    )
    return con


def olay_boyutu_olcum(istemci):
    """Ham JSONL örnek dosyasından gerçek ortalama olay bayt boyutunu ölçer (Z1)."""
    sayfa = istemci.list_objects_v2(Bucket="ham", Prefix="iot/")
    anahtar = next(o["Key"] for o in sayfa["Contents"] if o["Key"].endswith(".jsonl"))
    govde = istemci.get_object(Bucket="ham", Key=anahtar)["Body"].read().decode("utf-8")
    satirlar = [s for s in govde.splitlines() if s.strip()]
    baytlar = [len(s.encode("utf-8")) for s in satirlar[:5000]]
    ort_bayt = sum(baytlar) / len(baytlar)
    return round(ort_bayt, 2), satirlar[:3]


def main():
    os.makedirs(KANIT, exist_ok=True)
    os.makedirs(CIKTI, exist_ok=True)
    istemci = s3()
    satirlar = []

    # 1. Z1 Olay başı bayt ölçümü
    ort_bayt, ornekler = olay_boyutu_olcum(istemci)
    satirlar.append(["Z1", "olay_ortalama_bayt", 5000, ort_bayt, "bayt", "S3 ham JSONL ilk 5000 satır ortalaması"])
    print(f"✓ Z1 Ortalama olay boyutu: {ort_bayt} bayt")

    # 2. Z2 & Z4 S3 dosya sayısı ve boyutları
    hedefler = [
        ("ham", "iot/", "ham_json"),
        ("islenmis", "iot/", "parquet_zstd_uretim"),
        ("islenmis", "iot_test_snappy/", "parquet_snappy"),
        ("islenmis", "iot_test_zstd/", "parquet_zstd"),
        ("islenmis", "iot_test_gzip/", "parquet_gzip"),
    ]
    for kova, onek, etiket in hedefler:
        n, b = s3_prefix_ozet(istemci, kova, onek)
        mb = round(b / (1024 * 1024), 3)
        ort_kb = round((b / n) / 1024, 2) if n else 0
        satirlar.append(["Z2/Z4", f"{etiket}_boyut_mb", 1, mb, "MB", f"s3://{kova}/{onek}"])
        satirlar.append(["Z4", f"{etiket}_dosya_sayisi", 1, n, "dosya", f"ort={ort_kb} KB/dosya"])
        print(f"  {etiket:<22}: {n:4d} dosya | {mb:8.3f} MB | ort {ort_kb:8.2f} KB")

    # 3. Spark tarafından kaydedilen tüm ölçümleri birleştir (aynı deney/tekrar için en güncel ölçümü koru)
    spark_csv = os.path.join(CIKTI, "spark_olcumler.csv")
    if os.path.exists(spark_csv):
        spark_map = {}
        with open(spark_csv, encoding="utf-8") as f:
            r = csv.reader(f)
            next(r, None)
            for row in r:
                if len(row) >= 6:
                    spark_map[(row[0], row[1], row[2])] = row
        for row in spark_map.values():
            satirlar.append(row)

    # 4. Z6 MongoDB servis gecikme ölçümlerini ekle
    srv_csv = os.path.join(CIKTI, "servis_gecikme.csv")
    if os.path.exists(srv_csv):
        with open(srv_csv, encoding="utf-8") as f:
            r = csv.DictReader(f)
            for row in r:
                satirlar.append([
                    "Z6",
                    f"{row['desen']}_p99",
                    int(row["ornek_sayisi"]),
                    float(row["p99_ms"]),
                    "ms",
                    f"ort={row['ort_ms']} ms, p50={row['p50_ms']} ms",
                ])

    # 5. Z8 Akış metriklerini özetle
    akis_jsonl = os.path.join(CIKTI, "akis_metrikleri.jsonl")
    if os.path.exists(akis_jsonl):
        gruplar = {}
        with open(akis_jsonl, encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                k = json.loads(line)
                ana = (k.get("etiket", "varsayilan"), k.get("sorgu", "sorgu"))
                g = gruplar.setdefault(ana, {"girdi": 0, "dusen": 0, "batch": 0, "sureler": []})
                g["girdi"] += int(k.get("numInputRows") or 0)
                g["dusen"] += int(k.get("numRowsDroppedByWatermark") or 0)
                g["batch"] += 1
                g["sureler"].append(float(k.get("triggerExecutionMs") or 0))
        for (etiket, sorgu), g in sorted(gruplar.items()):
            ort_ms = round(sum(g["sureler"]) / max(len(g["sureler"]), 1), 1)
            satirlar.append([
                "Z8",
                f"akis_{etiket}_{sorgu}_girdi",
                g["batch"],
                g["girdi"],
                "satir",
                f"ort_batch={ort_ms} ms, max_dusen_watermark={g['dusen']}",
            ])

    # kanit/olcumler.csv dosyasına yaz
    hedef_csv = os.path.join(KANIT, "olcumler.csv")
    with open(hedef_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["bilesen", "olcum", "tekrar", "sonuc", "birim", "aciklama"])
        w.writerows(satirlar)
    print(f"✓ Tüm ölçümler birleştirildi: {hedef_csv} ({len(satirlar)} satır)")


if __name__ == "__main__":
    main()
