"""
Tiện ích dùng chung cho các script phân tích: đường dẫn, đọc kết quả MapReduce, bản đồ, lưu hình.

Mỗi file kết quả trong results/<mode>/ là TSV không header, gộp từ các file part-* trên HDFS.
Hàm load() gắn tên cột theo đúng định dạng output đã ghi trong Javadoc của từng job.
"""
from __future__ import annotations

import sys
from dataclasses import dataclass, field
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # vẽ ra file, không cần cửa sổ
import matplotlib.pyplot as plt
import pandas as pd

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
RESULTS = ROOT / "results"
REPORT = ROOT / "report"

# Tên cột cho từng file kết quả (khớp với Output trong Javadoc của job Java)
COLUMNS: dict[str, list[str]] = {
    "q0_quality": ["year_month", "vendor", "status", "count"],
    "q1a_hourly": ["date", "hour", "trips", "revenue", "minutes", "miles"],
    "q1b_weekly_profile": ["dow", "hour", "n_days", "mean", "std", "cv", "min", "max"],
    "q1c_daily_anomaly": ["date", "dow", "trips", "baseline", "deviation_pct"],
    "q2a_zone_economics": ["zone", "band", "trips", "revenue", "minutes", "miles", "revenue_sq", "tip", "total"],
    "q2b_concentration": ["type", "c1", "c2", "c3", "c4", "c5", "c6", "c7"],
    "q3a_speed_profile": ["day_type", "borough", "hour", "n", "mean", "p10", "p25", "p50", "p75", "p90"],
    "q3b_travel_time": ["day_type", "band", "pu_borough", "do_borough", "dist", "n", "mean",
                        "p10", "p25", "p50", "p75", "p90"],
    "q4a_tip_distribution": ["base", "bin", "count"],
    "q4b_tip_factors": ["factor", "value", "trips", "tip_pct", "tip_pct_sq", "zero_tip", "tip", "fare"],
    "q5a_od_matrix": ["pu", "do", "band", "trips"],
    "q5b_top_routes": ["rank", "pu", "do", "trips"],
    "q5b_top_routes_inter": ["rank", "pu", "do", "trips"],
    "q5c_top_destinations": ["pu", "rank", "do", "trips", "share_pct"],
    "q5d_net_flow": ["day_type", "band", "zone", "events", "pickups", "dropoffs"],
    "q6a_cbd_fee_share": ["role", "zone", "trips", "charged"],
    "q6b_period_stats": ["type", "a", "b", "trips", "revenue", "minutes", "miles", "total", "cbd_fee", "fare"],
    "q6c_change_2024H1_2025H1": ["zone", "borough", "zone_name", "is_cbd", "base_trips", "cmp_trips",
                                 "trip_change_pct", "base_speed", "cmp_speed", "base_avg_total", "cmp_avg_total"],
    "q6c_change_2025H1_2026H1": ["zone", "borough", "zone_name", "is_cbd", "base_trips", "cmp_trips",
                                 "trip_change_pct", "base_speed", "cmp_speed", "base_avg_total", "cmp_avg_total"],
}

DOW_VI = {1: "T2", 2: "T3", 3: "T4", 4: "T5", 5: "T6", 6: "T7", 7: "CN"}
BAND_ORDER = ["NIGHT", "EARLY", "AM_PEAK", "MIDDAY", "PM_PEAK", "EVENING"]
BAND_VI = {"NIGHT": "Đêm 0–4h", "EARLY": "Sáng sớm 5–6h", "AM_PEAK": "Cao điểm sáng 7–9h",
           "MIDDAY": "Giữa ngày 10–15h", "PM_PEAK": "Cao điểm chiều 16–19h", "EVENING": "Tối 20–23h"}
BOROUGH_ORDER = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR"]


@dataclass
class Context:
    """Thông tin chung truyền cho mọi bước phân tích."""
    mode: str                                # "full" hoặc "sample"
    findings: list[str] = field(default_factory=list)

    @property
    def results(self) -> Path:
        return RESULTS / self.mode

    @property
    def figures(self) -> Path:
        p = REPORT / ("figures" if self.mode == "full" else f"figures_{self.mode}")
        p.mkdir(parents=True, exist_ok=True)
        return p

    def has(self, name: str) -> bool:
        return (self.results / f"{name}.tsv").exists()

    def load(self, name: str) -> pd.DataFrame:
        path = self.results / f"{name}.tsv"
        df = pd.read_csv(path, sep="\t", header=None, names=COLUMNS.get(name), keep_default_na=False,
                         na_values=["NA", "NaN"])
        return df

    def note(self, section: str, text: str) -> None:
        """Ghi một phát hiện (số liệu chính) để tổng hợp vào results/<mode>/findings.md."""
        self.findings.append(f"- **{section}**: {text}")
        print(f"  [{section}] {text}")

    def save(self, fig: plt.Figure, name: str) -> Path:
        path = self.figures / f"{name}.png"
        fig.savefig(path, dpi=300, bbox_inches="tight")
        plt.close(fig)
        print(f"  -> {path.relative_to(ROOT)}")
        return path


def setup_style() -> None:
    import seaborn as sns
    sns.set_theme(style="whitegrid", context="notebook")
    plt.rcParams.update({
        "font.family": "DejaVu Sans",   # có đủ dấu tiếng Việt
        "figure.dpi": 100,
        "axes.titleweight": "bold",
        "axes.titlesize": 12,
    })


def zone_lookup() -> pd.DataFrame:
    z = pd.read_csv(DATA / "ref" / "taxi_zone_lookup.csv")
    return z.rename(columns={"LocationID": "zone", "Borough": "borough", "Zone": "zone_name"})


_ZONES_GDF = None


def zones_gdf():
    """Bản đồ khu vực taxi (GeoDataFrame, hệ tọa độ gốc EPSG:2263 của New York)."""
    global _ZONES_GDF
    if _ZONES_GDF is None:
        import geopandas as gpd
        g = gpd.read_file(DATA / "ref" / "taxi_zones" / "taxi_zones.shp")
        # Shapefile đã có cột "zone" là TÊN khu vực; đổi tên để cột "zone" là mã số như mọi file kết quả
        g = g.rename(columns={"zone": "zone_name", "LocationID": "zone"})[["zone", "zone_name", "borough", "geometry"]]
        g["zone"] = g["zone"].astype(int)
        _ZONES_GDF = g.dissolve(by="zone", as_index=False)  # gộp nếu một zone có nhiều dòng
    return _ZONES_GDF


def choropleth(ax, values: pd.DataFrame, column: str, title: str, cmap: str = "viridis",
               center_zero: bool = False, legend_label: str = "") -> None:
    """Vẽ bản đồ màu theo zone. values cần cột 'zone' và cột giá trị."""
    from matplotlib.colors import TwoSlopeNorm
    g = zones_gdf().merge(values[["zone", column]], on="zone", how="left")
    g.plot(ax=ax, color="#eeeeee", edgecolor="white", linewidth=0.2)
    data = g.dropna(subset=[column])
    from matplotlib.colors import Normalize
    norm = None
    if center_zero and len(data):
        lim = max(abs(data[column].quantile(0.02)), abs(data[column].quantile(0.98)), 1e-9)
        norm = TwoSlopeNorm(vmin=-lim, vcenter=0, vmax=lim)
    elif len(data):
        # Phải truyền norm rõ ràng: nếu để None, thanh màu của geopandas hiển thị 0–1 thay vì giá trị thật.
        # Cắt ở phân vị 2%–98% để vài khu vực rất ít chuyến không làm nhạt màu của toàn bản đồ.
        norm = Normalize(vmin=data[column].quantile(0.02), vmax=data[column].quantile(0.98))
    data.plot(ax=ax, column=column, cmap=cmap, norm=norm, edgecolor="white", linewidth=0.2, legend=True,
              legend_kwds={"shrink": 0.6, "label": legend_label})
    ax.set_title(title)
    ax.set_axis_off()
