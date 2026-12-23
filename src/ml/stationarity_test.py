"""Kiểm định tính dừng ADF và tương quan London - nội địa (báo cáo mục 3.3.2, Bảng 3.10; slide 16).

Chạy từ thư mục gốc:           python -m src.ml.stationarity_test
Lấy dữ liệu đến một ngày:      python -m src.ml.stationarity_test --until 2026-12-12
"""
import argparse
import sys

import numpy as np
import pandas as pd
from statsmodels.tsa.stattools import adfuller

from src.ml.compare_models import build_features, read_panel

ALPHA = 0.05


def adf_table(panel, province="DAK_LAK"):
    """H0 của ADF: chuỗi không dừng. Bác bỏ H0 (chuỗi dừng) khi p < ALPHA."""
    d = panel[panel.province == province].sort_values("date")
    domestic, london = np.log(d.price), np.log(d.london)
    series = {"ln giá nội địa": domestic, "ln giá London quy đổi": london,
              "% thay đổi nội địa": domestic.diff().dropna(), "% thay đổi London": london.diff().dropna()}
    rows = []
    for name, s in series.items():
        stat, p, lags, n, critical, _ = adfuller(s, autolag="AIC")
        rows.append({"Chuỗi": name, "Thống kê ADF": round(stat, 2), "Mốc 5%": round(critical["5%"], 2),
                     "p": "< 0.001" if p < 0.001 else f"{p:.3f}", "Độ trễ": lags, "Số quan sát": n,
                     "Kết luận": "Dừng" if p < ALPHA else "Không dừng"})
    return pd.DataFrame(rows)


def london_correlation(panel):
    """Pearson r và hệ số dốc giữa biến động London phiên T và nội địa phiên T+1, bốn tỉnh."""
    f = build_features(panel).dropna(subset=["lon_r1", "y1"])
    return np.corrcoef(f.lon_r1, f.y1)[0, 1], np.polyfit(f.lon_r1, f.y1, 1)[0], len(f)


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--until", type=pd.Timestamp, help="chỉ dùng dữ liệu đến ngày này (YYYY-MM-DD)")
    args = ap.parse_args()
    panel = read_panel()
    if args.until is not None:
        panel = panel[panel.date <= args.until]
    print(f"Dữ liệu đến {panel.date.max():%d/%m/%Y}, {len(panel)} dòng\n")
    print("1. Kiểm định ADF, chuỗi Đắk Lắk")
    print(adf_table(panel).to_string(index=False))
    r, slope, n = london_correlation(panel)
    print(f"\n2. London phiên T và nội địa phiên T+1: r = {r:.2f}, hệ số dốc = {slope:.2f}, n = {n}")


if __name__ == "__main__":
    main()
