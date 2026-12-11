"""Leakage and segment checks for src.ml.factor_forecast.

Run from the repo root: python -m pytest tests   (without pytest: PYTHONPATH=. python tests/test_factor_forecast.py)
"""
import numpy as np
import pandas as pd

from src.ml.factor_forecast import NEXT_FEATURES, RANGE_FEATURES, build_features, drop_probability


def panel(days=120, gap_at=None):
    dates = pd.bdate_range("2024-01-01", periods=days)
    if gap_at is not None:  # a 10-day hole splits the series into two segments
        dates = dates[:gap_at].append(dates[gap_at:] + pd.Timedelta(days=10))
    rng = np.random.default_rng(0)
    return pd.DataFrame({"date": dates, "province": "Dak Lak",
                         "coffee_price_vnd_kg": 100_000 * np.exp(np.cumsum(rng.normal(0, .01, days))),
                         "london_price_usd_ton": 4_000 * np.exp(np.cumsum(rng.normal(0, .01, days))),
                         "usd_vnd_rate": 25_000.0})


def test_features_do_not_change_when_the_future_changes():
    base = panel()
    cut = 80
    future_changed = base.copy()
    future_changed.loc[cut + 1:, ["coffee_price_vnd_kg", "london_price_usd_ton"]] *= 1.5
    a = build_features(base).iloc[:cut + 1][RANGE_FEATURES]
    b = build_features(future_changed).iloc[:cut + 1][RANGE_FEATURES]
    pd.testing.assert_frame_equal(a, b)


def test_labels_and_returns_do_not_cross_a_gap():
    data = build_features(panel(gap_at=60))
    assert data.loc[60, NEXT_FEATURES[:1]].isna().all()       # first quote after the gap has no return
    assert np.isnan(data.loc[59, "y1"])                       # last quote before the gap has no label
    assert np.isnan(data.loc[50, "y20"])


def test_drop_probability_reads_the_quantiles():
    q = np.log(np.array([[0.90, 0.95, 1.0, 1.05, 1.10]]))   # 5% quantile at -10%, 10% at -5%
    assert np.isclose(drop_probability(q)[0], 0.10)


def test_no_change_or_label_across_a_source_switch():
    data = build_features(panel().assign(source=["mendeley"] * 60 + ["bbw"] * 60))
    assert np.isnan(data.loc[60, "dom_r1"]) and np.isnan(data.loc[60, "lon_r1"])
    assert np.isnan(data.loc[59, "y1"]) and np.isnan(data.loc[45, "y20"])
    assert not np.isnan(data.loc[61, "dom_r1"])


if __name__ == "__main__":
    for name, test in list(globals().items()):
        if name.startswith("test_"):
            test()
            print("PASS", name)
