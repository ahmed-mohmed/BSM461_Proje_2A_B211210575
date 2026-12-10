# -*- coding: utf-8 -*-
"""Z9 CANLI PANO VE AKIŞ YAZICI (MongoDB Tabanlı IoT Telemetri Panosu).

- Spark Structured Streaming (is/akis_iskelet.py) mikro-yığın çıktılarını
  POST /api/ingest/anomali ve /api/ingest/saglik üzerinden alır ve MongoDB'ye
  idempotent biçimde (upsert) yazar.
- http://localhost:8501 adresinde her 3 saniyede otomatik yenilenen canlı IoT panosu sunar:
    1) Anlık Anomali Uyarıları (<= 5s hedefi)
    2) Sessiz / Düşen Sensörler (son görülme & kayıp durumu)
    3) Bölge ve Model Bazlı Özetler (toplu + akış)

Çalıştırma (araclar kapsayıcısında, `--profile servis` açıkken):
  docker compose exec araclar python analiz/pano.py
"""
import json
import os
import sys
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, "/kit/araclar")
from pymongo import MongoClient, DESCENDING, UpdateOne
from ortak import MONGO_ADRES

PORT = int(os.environ.get("PANO_PORT", "8501"))
_CLIENT = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)
_DB = _CLIENT["bsm461_iot"]


def pano_verisi_al():
    uyarilar = list(_DB.anomali_uyari.find({}, {"_id": 0}).sort("pencere_bas", DESCENDING).limit(15))
    saglik_say = _DB.sensor_durum.count_documents({})
    toplam_uyari = _DB.anomali_uyari.count_documents({})
    bolge_ozet = list(
        _DB.bolge_gunluk_ozet.aggregate([
            {"$group": {
                "_id": "$bolge",
                "olcum": {"$sum": "$olcum_sayisi"},
                "anomali": {"$sum": "$anomali_sayisi"},
                "ort_sicaklik": {"$avg": "$ort_sicaklik"},
            }},
            {"$sort": {"anomali": -1}},
        ])
    )
    en_sorunlu = list(_DB.sensor_kayip_ozet.find({}, {"_id": 0}).sort("anomali_yuzde", DESCENDING).limit(10))
    en_kayip = list(_DB.sensor_kayip_ozet.find({}, {"_id": 0}).sort("kayip_yuzde", DESCENDING).limit(10))

    # Son 120 saniyede görülmemiş sensörler (eğer akış aktifse)
    akistan_gelen = list(_DB.sensor_durum.find({"canli_olay_sayisi": {"$exists": True}}, {"_id": 0})
                         .sort("son_olay_zamani", DESCENDING).limit(200))
    return {
        "zaman": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "izlenen_sensor": saglik_say,
        "canli_sensor_sayisi": len(akistan_gelen),
        "toplam_uyari": toplam_uyari,
        "uyarilar": uyarilar,
        "bolge_ozet": bolge_ozet,
        "en_sorunlu": en_sorunlu,
        "en_kayip": en_kayip,
        "canli_sensorler": akistan_gelen[:15],
    }


HTML_SABLON = """<!doctype html>
<html lang="tr">
<head>
<meta charset="utf-8">
<title>BSM 461 · IoT Telemetri & Anomali Panosu (B211210575)</title>
<style>
  body { font-family: 'Segoe UI', system-ui, sans-serif; background:#0f172a; color:#e2e8f0; margin:0; padding:20px; }
  h1 { margin:0 0 6px 0; font-size:22px; color:#38bdf8; }
  .sub { color:#94a3b8; font-size:13px; margin-bottom:18px; }
  .grid { display:grid; grid-template-columns: repeat(4, 1fr); gap:14px; margin-bottom:18px; }
  .card { background:#1e293b; border:1px solid #334155; border-radius:10px; padding:14px; }
  .kpi-val { font-size:26px; font-weight:700; color:#f8fafc; margin-top:4px; }
  .kpi-lbl { font-size:12px; color:#94a3b8; text-transform:uppercase; }
  .cols { display:grid; grid-template-columns: 1fr 1fr; gap:16px; margin-bottom:16px; }
  table { width:100%; border-collapse:collapse; font-size:12.5px; }
  th, td { text-align:left; padding:7px 8px; border-bottom:1px solid #334155; }
  th { color:#94a3b8; font-weight:600; }
  .badge-red { background:#991b1b; color:#fecaca; padding:2px 7px; border-radius:999px; font-size:11px; }
  .badge-amber { background:#92400e; color:#fde68a; padding:2px 7px; border-radius:999px; font-size:11px; }
  .badge-green { background:#166534; color:#bbf7d0; padding:2px 7px; border-radius:999px; font-size:11px; }
  h2 { font-size:15px; color:#cbd5e1; margin:0 0 10px 0; }
</style>
</head>
<body>
  <h1>BSM 461 · Gerçek Zamanlı IoT Sensör Telemetrisi ve Anomali Panosu</h1>
  <div class="sub">Grup Kodu: <b>B211210575</b> · Şube: <b>2A</b> · Şablon: <b>iot</b> · Servis Deposu: <b>MongoDB 7.0 (p99 &le; 50 ms)</b> · Son Güncelleme: <span id="ts">-</span></div>

  <div class="grid">
    <div class="card"><div class="kpi-lbl">İzlenen Sensör</div><div class="kpi-val" id="k_sensor">-</div></div>
    <div class="card"><div class="kpi-lbl">Akışta Aktif Sensör</div><div class="kpi-val" id="k_canli">-</div></div>
    <div class="card"><div class="kpi-lbl">Anomali Pencere Uyarısı</div><div class="kpi-val" id="k_uyari" style="color:#f87171">-</div></div>
    <div class="card"><div class="kpi-lbl">Uyarı Hedefi / Watermark</div><div class="kpi-val" style="color:#34d399">&le; 5s / 2dk</div></div>
  </div>

  <div class="cols">
    <div class="card">
      <h2>Son Anlık Anomali Uyarıları (Akış Sorusu 1 · Sıcaklık &gt; 40°C / Titreşim &gt; 1.0 g)</h2>
      <table><thead><tr><th>Sensör</th><th>Bölge</th><th>Pencere</th><th>Adet</th><th>Max °C</th><th>Max g</th></tr></thead>
      <tbody id="t_uyari"></tbody></table>
    </div>
    <div class="card">
      <h2>Bölge Bazında Toplu Özet (14 Gün · ~3M Olay)</h2>
      <table><thead><tr><th>Bölge</th><th>Ölçüm</th><th>Anomali</th><th>Ort °C</th></tr></thead>
      <tbody id="t_bolge"></tbody></table>
    </div>
  </div>

  <div class="cols">
    <div class="card">
      <h2>En Yüksek Anomali Oranlı Sensörler (Toplu Soru 2 · Arızalı TX-200 Kümesi)</h2>
      <table><thead><tr><th>Sensör</th><th>Model</th><th>Bölge</th><th>Anomali %</th><th>Ort °C</th></tr></thead>
      <tbody id="t_sorunlu"></tbody></table>
    </div>
    <div class="card">
      <h2>En Yüksek Veri Kaybı / Sessizlik Yaşayan Sensörler (Toplu Soru 2)</h2>
      <table><thead><tr><th>Sensör</th><th>Model</th><th>Ölçüm</th><th>Beklenen</th><th>Kayıp %</th></tr></thead>
      <tbody id="t_kayip"></tbody></table>
    </div>
  </div>

<script>
async function yenile() {
  try {
    const r = await fetch('/api/ozet');
    const d = await r.json();
    document.getElementById('ts').textContent = d.zaman;
    document.getElementById('k_sensor').textContent = d.izlenen_sensor;
    document.getElementById('k_canli').textContent = d.canli_sensor_sayisi;
    document.getElementById('k_uyari').textContent = d.toplam_uyari;

    document.getElementById('t_uyari').innerHTML = d.uyarilar.map(u =>
      `<tr><td><b>${u.sensor_id}</b></td><td>${u.bolge}</td><td>${(u.pencere_bas||'').slice(11,19)}</td>`+
      `<td><span class="badge-red">${u.anomali_sayisi}</span></td><td>${u.max_sicaklik}</td><td>${u.max_titresim}</td></tr>`
    ).join('') || '<tr><td colspan="6">Henüz canlı anomali akışı yok.</td></tr>';

    document.getElementById('t_bolge').innerHTML = d.bolge_ozet.map(b =>
      `<tr><td><b>${b._id}</b></td><td>${b.olcum.toLocaleString('tr-TR')}</td>`+
      `<td>${b.anomali.toLocaleString('tr-TR')}</td><td>${b.ort_sicaklik.toFixed(2)}</td></tr>`
    ).join('');

    document.getElementById('t_sorunlu').innerHTML = d.en_sorunlu.map(s =>
      `<tr><td><b>${s.sensor_id}</b></td><td>${s.model}</td><td>${s.bolge}</td>`+
      `<td><span class="badge-red">%${s.anomali_yuzde}</span></td><td>${s.ort_sicaklik}</td></tr>`
    ).join('');

    document.getElementById('t_kayip').innerHTML = d.en_kayip.map(s =>
      `<tr><td><b>${s.sensor_id}</b></td><td>${s.model}</td><td>${s.olcum_sayisi.toLocaleString('tr-TR')}</td>`+
      `<td>${Math.round(s.beklenen_olcum).toLocaleString('tr-TR')}</td><td><span class="badge-amber">%${s.kayip_yuzde}</span></td></tr>`
    ).join('');
  } catch (e) {}
}
yenile();
setInterval(yenile, 3000);
</script>
</body>
</html>
"""


class PanoHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _json_yanit(self, kod, veri):
        govde = json.dumps(veri, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(kod)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(govde)))
        self.end_headers()
        self.wfile.write(govde)

    def do_GET(self):
        if self.path == "/api/ozet":
            self._json_yanit(200, pano_verisi_al())
        else:
            govde = HTML_SABLON.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(govde)))
            self.end_headers()
            self.wfile.write(govde)

    def do_POST(self):
        uzunluk = int(self.headers.get("Content-Length", "0"))
        ham = self.rfile.read(uzunluk)
        kayitlar = json.loads(ham.decode("utf-8")) if ham else []
        simdi = datetime.now(timezone.utc).isoformat()

        if self.path == "/api/ingest/anomali" and kayitlar:
            isler = []
            for k in kayitlar:
                k["guncelleme"] = simdi
                isler.append(UpdateOne({"_id": k["uyari_id"]}, {"$set": k}, upsert=True))
            _DB.anomali_uyari.bulk_write(isler, ordered=False)
            self._json_yanit(200, {"ok": len(isler)})
        elif self.path == "/api/ingest/saglik" and kayitlar:
            isler = []
            for k in kayitlar:
                isler.append(
                    UpdateOne(
                        {"_id": k["sensor_id"]},
                        {
                            "$set": {
                                "sensor_id": k["sensor_id"],
                                "bolge": k["bolge"],
                                "canli_olay_sayisi": k["olay_sayisi"],
                                "canli_ort_sicaklik": k["ort_sicaklik"],
                                "canli_max_titresim": k["max_titresim"],
                                "son_olay_zamani": k["son_olay_zamani"],
                                "son_guncelleme": simdi,
                            }
                        },
                        upsert=True,
                    )
                )
            _DB.sensor_durum.bulk_write(isler, ordered=False)
            self._json_yanit(200, {"ok": len(isler)})
        else:
            self._json_yanit(404, {"hata": "bilinmeyen yol"})


if __name__ == "__main__":
    print(f"✓ Canlı IoT Pano başlatıldı: http://0.0.0.0:{PORT}")
    ThreadingHTTPServer(("0.0.0.0", PORT), PanoHandler).serve_forever()
