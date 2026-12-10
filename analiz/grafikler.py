# -*- coding: utf-8 -*-
"""Z10 GRAFİK ÜRETİCİSİ — Toplu sorular ve veri kalitesi için yayın kalitesinde PNG grafikler.

Yerel Python'da (matplotlib & pandas) veya Docker dışında çalıştırılır:
  python analiz/grafikler.py
"""
import os
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker

plt.rcParams["font.sans-serif"] = ["DejaVu Sans", "Arial"]
plt.rcParams["axes.unicode_minus"] = False

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CIKTI = os.path.join(KOK, "analiz", "cikti")
KANIT = os.path.join(KOK, "kanit")


def ciz_grafik1_bolge_anomali():
    """Toplu Soru 1: Bölgelere göre günlük ortalama sıcaklık ve model bazlı anomali oranı."""
    yol = os.path.join(CIKTI, "toplu_bolge_gunluk.csv")
    if not os.path.exists(yol):
        print(f"Atlandı (bulunamadı): {yol}")
        return
    df = pd.read_csv(yol)

    fig, axes = plt.subplots(1, 2, figsize=(12.5, 4.8), dpi=200)

    # Sol: Bölge bazlı ortalama sıcaklık (bolge_kayma desenini gösterir)
    bolge = df.groupby("bolge")["ort_sicaklik"].mean().sort_values(ascending=True)
    renkler = ["#3b82f6" if v < 22 else ("#f59e0b" if v < 27 else "#ef4444") for v in bolge.values]
    bars = axes[0].barh(bolge.index, bolge.values, color=renkler, edgecolor="#1e293b", linewidth=0.6)
    axes[0].set_title("Bölge Bazında Ortalama Sıcaklık (14 Gün)", fontsize=11, fontweight="bold")
    axes[0].set_xlabel("Ortalama Sıcaklık (°C)")
    axes[0].grid(axis="x", linestyle="--", alpha=0.4)
    for b in bars:
        axes[0].text(b.get_width() + 0.3, b.get_y() + b.get_height() / 2, f"{b.get_width():.1f}°C",
                     va="center", fontsize=8.5)
    axes[0].set_xlim(0, max(bolge.values) * 1.16)

    # Sağ: Model bazlı anomali yüzdesi (TX-200 arızalı kümesini ortaya çıkarır)
    model = (
        df.groupby("model")
          .apply(lambda g: 100.0 * g["anomali_sayisi"].sum() / g["olcum_sayisi"].sum(), include_groups=False)
          .sort_values(ascending=False)
    )
    m_renk = ["#dc2626" if m == "TX-200" else "#64748b" for m in model.index]
    mbars = axes[1].bar(model.index, model.values, color=m_renk, edgecolor="#1e293b", linewidth=0.6)
    axes[1].set_title("Sensör Modeline Göre Anomali Oranı (%)", fontsize=11, fontweight="bold")
    axes[1].set_ylabel("Anomali Oranı (%)")
    axes[1].grid(axis="y", linestyle="--", alpha=0.4)
    for b in mbars:
        axes[1].text(b.get_x() + b.get_width() / 2, b.get_height() + 0.05, f"%{b.get_height():.2f}",
                     ha="center", fontsize=9)
    axes[1].set_ylim(0, max(model.values) * 1.2)

    fig.suptitle("Toplu Soru 1 — Bölgesel Sıcaklık Dağılımı ve Arızalı TX-200 Model Kümesi (Grup B211210575)",
                 fontsize=12, fontweight="bold", y=1.02)
    plt.tight_layout()
    hedef = os.path.join(KANIT, "grafik1_bolge_model_anomali.png")
    fig.savefig(hedef, bbox_inches="tight")
    plt.close(fig)
    print(f"✓ Grafik 1 kaydedildi: {hedef}")


def ciz_grafik2_sensor_kayip():
    """Toplu Soru 2: Sensör bazlı veri kaybı / sessizlik ve arıza anomalisi."""
    yol = os.path.join(CIKTI, "toplu_sensor_saglik.csv")
    if not os.path.exists(yol):
        print(f"Atlandı (bulunamadı): {yol}")
        return
    df = pd.read_csv(yol)
    df["s_no"] = df["sensor_id"].str.replace("sensor-", "").astype(int)
    df = df.sort_values("s_no")

    fig, axes = plt.subplots(2, 1, figsize=(12.5, 6.8), dpi=200, sharex=True)

    # Üst: Kayıp % (kayip_mod=17 -> ~%22 kayıp, sus_mod=23 -> ~%8.3 sessizlik)
    renk_k = []
    for _, r in df.iterrows():
        n = int(r["s_no"])
        if n % 17 == 0:
            renk_k.append("#dc2626")
        elif n % 23 == 0:
            renk_k.append("#f59e0b")
        else:
            renk_k.append("#94a3b8")
    axes[0].bar(df["s_no"], df["kayip_yuzde"], color=renk_k, width=0.85)
    axes[0].set_title("Sensör Başına Veri Kaybı ve Saatlik Sessizlik Oranı (%)", fontsize=11, fontweight="bold")
    axes[0].set_ylabel("Kayıp Oranı (%)")
    axes[0].axhline(0, color="#334155", linewidth=0.8)
    axes[0].grid(axis="y", linestyle="--", alpha=0.4)
    # Açıklama kutusu
    from matplotlib.patches import Patch
    axes[0].legend(
        handles=[
            Patch(facecolor="#dc2626", label="Paket kaybı sensörleri (mod 17, ~%22)"),
            Patch(facecolor="#f59e0b", label="Saatlik 5 dk susan sensörler (mod 23, ~%8.3)"),
            Patch(facecolor="#94a3b8", label="Normal sensörler"),
        ],
        loc="upper right", fontsize=8.5,
    )

    # Alt: Anomali % (sensor-098..107 arızalı grup!)
    renk_a = ["#b91c1c" if 98 <= int(n) <= 107 else "#3b82f6" for n in df["s_no"]]
    axes[1].bar(df["s_no"], df["anomali_yuzde"], color=renk_a, width=0.85)
    axes[1].set_title("Sensör Başına Anomali Oranı (%) — sensor-098..107 Arızalı Grubu", fontsize=11, fontweight="bold")
    axes[1].set_xlabel("Sensör Numarası (sensor-001 .. sensor-200)")
    axes[1].set_ylabel("Anomali Oranı (%)")
    axes[1].grid(axis="y", linestyle="--", alpha=0.4)
    axes[1].legend(
        handles=[
            Patch(facecolor="#b91c1c", label="Arızalı küme (sensor-098..107, TX-200)"),
            Patch(facecolor="#3b82f6", label="Diğer sensörler (~%0.3 taban anomali)"),
        ],
        loc="upper right", fontsize=8.5,
    )

    plt.tight_layout()
    hedef = os.path.join(KANIT, "grafik2_sensor_kayip_ariza.png")
    fig.savefig(hedef, bbox_inches="tight")
    plt.close(fig)
    print(f"✓ Grafik 2 kaydedildi: {hedef}")


def ciz_grafik3_saatlik_dongu():
    """Saatlik sıcaklık sinüs döngüsü (24 saat, Türkiye saati) — ekstra doğrulama grafiği."""
    yol = os.path.join(CIKTI, "toplu_saatlik_desen.csv")
    if not os.path.exists(yol):
        return
    df = pd.read_csv(yol)
    fig, ax = plt.subplots(figsize=(10.5, 4.4), dpi=200)
    for bolge, g in df.groupby("bolge"):
        g = g.sort_values("tr_saat")
        ax.plot(g["tr_saat"], g["ort_sicaklik"], marker="o", markersize=3.5, linewidth=1.8, label=bolge)
    ax.set_title("Günün Saatine Göre Bölgesel Ortalama Sıcaklık Döngüsü (UTC+3)", fontsize=11, fontweight="bold")
    ax.set_xlabel("Saat (TR Saati)")
    ax.set_ylabel("Ortalama Sıcaklık (°C)")
    ax.set_xticks(range(0, 24, 2))
    ax.grid(True, linestyle="--", alpha=0.4)
    ax.legend(ncol=4, fontsize=8, loc="upper left")
    plt.tight_layout()
    hedef = os.path.join(KANIT, "grafik3_saatlik_sicaklik.png")
    fig.savefig(hedef, bbox_inches="tight")
    plt.close(fig)
    print(f"✓ Grafik 3 kaydedildi: {hedef}")


if __name__ == "__main__":
    os.makedirs(KANIT, exist_ok=True)
    ciz_grafik1_bolge_anomali()
    ciz_grafik2_sensor_kayip()
    ciz_grafik3_saatlik_dongu()
