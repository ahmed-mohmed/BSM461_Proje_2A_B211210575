# -*- coding: utf-8 -*-
"""Z6 SERVİS DEPOSU (MongoDB) — Veri Modeli, İndeksler, Toplu Yükleme ve p99 Gecikme Ölçümü.

Çalıştırma (araclar kapsayıcısında, `--profile servis` açıkken):
  docker compose exec araclar python is/servis_yukle.py
"""
import csv
import os
import random
import statistics
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
import pandas as pd
from pymongo import MongoClient, ASCENDING, DESCENDING, UpdateOne
from ortak import MONGO_ADRES

CIKTI_DIZIN = "/kit/analiz/cikti"
KANIT_DIZIN = "/kit/kanit"


def baglan():
    istemci = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)
    db = istemci["bsm461_iot"]
    return istemci, db


def indeksleri_kur(db):
    """Erişim desenlerine göre bileşik ve TTL indekslerini oluşturur (Z6)."""
    # 1. Anomali uyarıları: bölge + zaman sırası ve sensör bazlı son uyarılar (p99 <= 50 ms)
    db.anomali_uyari.create_index([("sensor_id", ASCENDING), ("pencere_bas", DESCENDING)])
    db.anomali_uyari.create_index([("bolge", ASCENDING), ("pencere_bas", DESCENDING)])
    db.anomali_uyari.create_index([("pencere_bas", DESCENDING)])

    # 2. Canlı sensör sağlığı: her sensör için tek doküman (idempotent upsert, _id = sensor_id)
    db.sensor_durum.create_index([("bolge", ASCENDING), ("son_guncelleme", DESCENDING)])
    db.sensor_durum.create_index([("son_olay_zamani", ASCENDING)])

    # 3. Toplu bölge-model günlük özet: pano tarih aralığı sorguları
    db.bolge_gunluk_ozet.create_index([("tarih", DESCENDING), ("bolge", ASCENDING), ("model", ASCENDING)])

    # 4. Toplu sensör kayıp/arıza sıralaması
    db.sensor_kayip_ozet.create_index([("anomali_yuzde", DESCENDING)])
    db.sensor_kayip_ozet.create_index([("kayip_yuzde", DESCENDING)])
    print("✓ MongoDB indeksleri kuruldu.")


def toplu_ozetleri_yukle(db):
    """Toplu iş çıktısı CSV'lerini MongoDB koleksiyonlarına idempotent biçimde yükler."""
    bg_yol = os.path.join(CIKTI_DIZIN, "toplu_bolge_gunluk.csv")
    ss_yol = os.path.join(CIKTI_DIZIN, "toplu_sensor_saglik.csv")

    if os.path.exists(bg_yol):
        df_bg = pd.read_csv(bg_yol)
        isler = []
        for r in df_bg.to_dict(orient="records"):
            anahtar = f"{r['tarih']}_{r['bolge']}_{r['model']}"
            r["_id"] = anahtar
            isler.append(UpdateOne({"_id": anahtar}, {"$set": r}, upsert=True))
        if isler:
            db.bolge_gunluk_ozet.bulk_write(isler, ordered=False)
        print(f"✓ bolge_gunluk_ozet yüklendi: {len(isler)} belge")

    if os.path.exists(ss_yol):
        df_ss = pd.read_csv(ss_yol)
        isler = []
        for r in df_ss.to_dict(orient="records"):
            r["_id"] = r["sensor_id"]
            isler.append(UpdateOne({"_id": r["sensor_id"]}, {"$set": r}, upsert=True))
        if isler:
            db.sensor_kayip_ozet.bulk_write(isler, ordered=False)
        print(f"✓ sensor_kayip_ozet yüklendi: {len(isler)} belge")

        # Akış gelmeden önce başlangıç sensör durumlarını referans/gömme karışık modelle doldur
        durum_isler = []
        simdi = datetime.now(timezone.utc).isoformat()
        for r in df_ss.to_dict(orient="records"):
            belge = {
                "sensor_id": r["sensor_id"],
                "bolge": r["bolge"],
                "meta": {"model": r["model"], "kurulum_yili": int(r["kurulum_yili"])},
                "toplu_istatistik": {
                    "anomali_yuzde": float(r["anomali_yuzde"]),
                    "kayip_yuzde": float(r["kayip_yuzde"]),
                },
                "son_guncelleme": simdi,
            }
            durum_isler.append(UpdateOne({"_id": r["sensor_id"]}, {"$set": belge}, upsert=True))
        if durum_isler:
            db.sensor_durum.bulk_write(durum_isler, ordered=False)
        print(f"✓ sensor_durum başlatıldı: {len(durum_isler)} sensör")


def gecikme_olcumu(db, n=1000):
    """Senaryo kartındaki p99 <= 50 ms sınırına karşı gerçek MongoDB erişim gecikmesini ölçer."""
    sensorler = [f"sensor-{i:03d}" for i in range(1, 201)]
    bolgeler = ["Marmara", "Ege", "Akdeniz", "İç Anadolu", "Karadeniz", "Doğu Anadolu", "Güneydoğu"]
    r = random.Random(461)

    desenler = {
        "E1_sensor_nokta_sorgu": lambda: db.sensor_durum.find_one({"_id": r.choice(sensorler)}),
        "E2_en_anormal_10_sensor": lambda: list(
            db.sensor_kayip_ozet.find().sort("anomali_yuzde", DESCENDING).limit(10)
        ),
        "E3_bolge_gunluk_ozet": lambda: list(
            db.bolge_gunluk_ozet.find({"bolge": r.choice(bolgeler)}).sort("tarih", DESCENDING).limit(14)
        ),
        "E4_son_20_anomali_uyari": lambda: list(
            db.anomali_uyari.find().sort("pencere_bas", DESCENDING).limit(20)
        ),
    }

    satirlar = []
    print(f"── Z6 Servis Sorgu Gecikme Ölçümü ({n} sorgu/desen, sınır p99 <= 50 ms) ──")
    for ad, fn in desenler.items():
        # Isınma (warmup)
        for _ in range(20):
            fn()
        ms_liste = []
        for _ in range(n):
            t0 = time.perf_counter()
            fn()
            ms_liste.append((time.perf_counter() - t0) * 1000.0)
        ms_liste.sort()
        p50 = statistics.median(ms_liste)
        p95 = ms_liste[int(0.95 * n)]
        p99 = ms_liste[int(0.99 * n)]
        ort = statistics.mean(ms_liste)
        print(f"  {ad:<26} | ort={ort:5.2f} ms | p50={p50:5.2f} ms | p95={p95:5.2f} ms | p99={p99:5.2f} ms")
        satirlar.append([ad, round(ort, 3), round(p50, 3), round(p95, 3), round(p99, 3), n])

    os.makedirs(CIKTI_DIZIN, exist_ok=True)
    with open(os.path.join(CIKTI_DIZIN, "servis_gecikme.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["desen", "ort_ms", "p50_ms", "p95_ms", "p99_ms", "ornek_sayisi"])
        w.writerows(satirlar)


if __name__ == "__main__":
    istemci, db = baglan()
    indeksleri_kur(db)
    toplu_ozetleri_yukle(db)
    gecikme_olcumu(db, n=1000)
    istemci.close()
