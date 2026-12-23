import numpy as np
import pandas as pd

from src.ml.feature_aic import add_lags, compare, lags


def test_aic_finds_the_lagged_driver_and_rejects_noise():
    rng = np.random.default_rng(0)
    n = 2000
    d = pd.DataFrame({"province": "DAK_LAK", "segment": 0, "dom_r1": rng.normal(size=n),
                      "x": rng.normal(size=n), "z": rng.normal(size=n)})
    d = add_lags(d, ["dom_r1", "x", "z"])
    d["y1"] = 0.5 * d.x_l1 + rng.normal(size=n)       # y depends on yesterday's x only
    base = lags("dom_r1", 1)

    driver = compare(d, "y1", base, ["x"], lagged=True)
    best = driver.loc[driver.d_aic.idxmin()]
    assert best.lags == 2 and best.d_aic < -100       # x at lags 0..1 is enough
    assert driver.loc[driver.d_bic.idxmin()].lags == 2

    noise = compare(d, "y1", base, ["z"], lagged=True)
    assert noise.d_bic.min() > 0                      # BIC never pays for a pure-noise series


def test_lags_do_not_cross_provinces():
    d = pd.DataFrame({"province": ["A", "A", "B", "B"], "segment": 0, "dom_r1": [1.0, 2.0, 3.0, 4.0]})
    d = add_lags(d, ["dom_r1"])
    assert d.dom_r1_l1.isna().tolist() == [True, False, True, False]
