import numpy as np
import pandas as pd

from src.ml.feature_ablation import fuel_features, weather_features


def test_weather_uses_only_days_before_the_quote():
    days = pd.date_range("2000-01-01", "2020-12-31", freq="D")
    w = pd.DataFrame({"date": days, "province": "DAK_LAK", "rain": 1.0, "temperature": 20.0})
    spike = pd.Timestamp("2020-06-15")
    w.loc[w.date == spike, "temperature"] = 90.0
    x = weather_features(w).set_index("date")
    assert x.loc[spike, "temp7_anom"] < 1          # the quote day's own weather is not used
    assert x.loc[spike + pd.Timedelta(days=1), "temp7_anom"] > 5


def test_stale_fuel_price_is_missing():
    changes = pd.to_datetime(["2025-01-01", "2025-01-20", "2025-06-01"])  # 132-day gap before June
    fuel = pd.DataFrame({"date": np.repeat(changes, 2),
                         "series": ["FUEL/DO_0_05S_II_V1", "FUEL/XANG_E5_RON_92_II_V1"] * 3,
                         "fuel_price": [20000, 21000, 22000, 23000, 24000, 25000]})
    f = fuel_features(fuel).set_index("date")
    assert pd.Timestamp("2025-04-15") not in f.index   # last price older than MAX_FUEL_AGE
    assert np.isclose(f.loc[pd.Timestamp("2025-02-01"), "diesel_r30"], np.log(22000 / 20000))
