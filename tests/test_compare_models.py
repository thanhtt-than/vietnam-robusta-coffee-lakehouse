import numpy as np
import pandas as pd

from src.ml.compare_models import build_features


def test_no_return_or_label_across_gap():
    dates = list(pd.bdate_range("2024-01-01", periods=30)) + list(pd.bdate_range("2024-03-01", periods=30))
    panel = pd.DataFrame({"date": dates, "province": "DAK_LAK",
                          "price": np.linspace(100_000, 110_000, 60), "london": 90_000.0})
    x = build_features(panel)
    first_after_gap = x.index[x.date == pd.Timestamp("2024-03-01")][0]
    assert np.isnan(x.loc[first_after_gap, "dom_r1"])      # no return across the gap
    assert np.isnan(x.loc[first_after_gap - 1, "y1"])      # no label across the gap
    assert x.y7.notna().sum() == 2 * (30 - 7)


def test_pick_model_needs_significant_gain():
    from src.ml.compare_models import pick_model
    scores = pd.DataFrame({"horizon": 1, "period": "selection", "model": ["naive", "xgboost", "ridge_ecm"],
                           "mae": [100.0, 90.0, 95.0], "dm_p_vs_naive": [np.nan, 0.2, 0.01]})
    assert pick_model(scores, 1) == "ridge_ecm"          # xgboost is lower but not significant
    assert pick_model(scores.assign(dm_p_vs_naive=0.5), 1) == "naive"
