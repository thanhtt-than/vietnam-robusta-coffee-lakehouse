"""Verify the Vietnamese offline dashboard against the BBW ledger and CSV artifacts."""

import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import numpy as np
import pandas as pd
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[3]
OUTPUT = ROOT / "output/ml"
HOME = "Dự báo giá cà phê Robusta"


@contextmanager
def output_at(path):
    with patch.dict(os.environ, {"ROBUSTA_ML_OUTPUT": str(path)}):
        yield


def prices(value):
    return f"{value:,.0f} đ/kg".replace(",", ".")


def check_home(app, ledger):
    assert [item.value for item in app.title] == [HOME]
    buttons = [b.label for b in app.sidebar.button if b.key and b.key.startswith("dashboard_nav_")]
    assert buttons.count(HOME) == 1 and "So sánh thị trường" in buttons and "Cung & cầu" in buttons
    assert not {"Theo dõi dự báo", "Rủi ro và biến động", "Xuất khẩu cà phê", "Kết quả kiểm thử", "ML Features"} & set(buttons)
    directory = OUTPUT / "robusta_price_runs"
    run = directory / (directory / "latest.txt").read_text().strip()
    scores = pd.read_csv(run / "metrics.csv")
    predicted = pd.read_csv(run / "predictions.csv")
    for province in ("DAK_LAK", "GIA_LAI"):
        app.selectbox[0].set_value(province).run()
        quotes = ledger.loc[ledger.province.eq(province)]
        for horizon in (1, 7):
            app.selectbox[1].set_value(horizon).run()
            app.radio[0].set_value("Tỉnh đang chọn").run()
            assert not app.exception, app.exception
            forecasts = quotes.loc[quotes.horizon.eq(horizon)].sort_values("issued_at_utc", ascending=False)
            assert app.metric[1].value == prices(forecasts.predicted_vnd_kg.iloc[0])
            timestamp = pd.Timestamp(forecasts.issued_at_utc.iloc[0]).tz_convert("Asia/Ho_Chi_Minh")
            assert any(f"{timestamp:%d/%m/%Y %H:%M:%S}" in caption.value for caption in app.caption)
            scored = forecasts.scored_at_utc.notna()
            assert [m.value for m in app.metric[3:6]] == [str(len(scored)), str(scored.sum()), str((~scored).sum())]
            history = app.dataframe[0].value
            assert history["Dự báo (đ/kg)"].tolist() == forecasts.predicted_vnd_kg.tolist()
            assert history.loc[history["Trạng thái"].eq("Chờ giá thực tế"), "Sai số tuyệt đối (đ/kg)"].isna().all()
            assert history["Ngày đích"].eq("Chưa xác định ngày đích").sum() == forecasts.target_date.isna().sum()
            assert history["Trạng thái"].eq("Đã đối chiếu").sum() == int(scored.sum())
            if scored.any():
                np.testing.assert_allclose(history["Sai số tuyệt đối (đ/kg)"].dropna(),
                                           (forecasts.loc[scored,"predicted_vnd_kg"] - forecasts.loc[scored,"actual_vnd_kg"]).abs())
            import json
            traces = json.loads(app.get("plotly_chart")[0].proto.spec)["data"]
            point = next((trace for trace in traces if trace["name"] == "Dự báo đã phát hành"), None)
            assert (0 if point is None else len(point["x"])) == forecasts.target_date.nunique()
            ordered = ["naive", "ridge", "lightgbm"]
            test = scores.loc[scores.province_code.eq(province) & scores.horizon.eq(horizon)
                              & scores.split.eq("test")].set_index("model").loc[ordered]
            predictions = predicted.loc[predicted.province_code.eq(province) & predicted.horizon.eq(horizon)
                                        & predicted.split.eq("test")]
            recalculated = predictions.assign(abs_error=(predictions.prediction-predictions.actual).abs()).groupby("model")
            np.testing.assert_allclose(recalculated.abs_error.mean().loc[ordered], test.mae)
            np.testing.assert_array_equal(recalculated.size().loc[ordered], test.rows)
            table = app.dataframe[1].value
            np.testing.assert_allclose(table["MAE Test"], test.mae)
            np.testing.assert_array_equal(table["Mẫu Test"], test.rows)
            expected = 100 * (test.mae.loc["naive"] - test.mae) / test.mae.loc["naive"]
            np.testing.assert_allclose(expected, test.improvement_pct)
            assert table["Cải thiện Test"].tolist() == [f"{x:.2f}%".replace(".", ",") for x in expected]
            assert table["Lựa chọn"].tolist()[0] == "Chọn theo Validation gộp"
    print("PASS một trang Robusta: tỉnh, +1/+7, SQLite, ngày đích, MAE và cải thiện từ CSV")


def check():
    path = OUTPUT / "bbw_forward_price.sqlite"
    with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)) as db:
        ledger = pd.read_sql_query("SELECT * FROM price_forecasts", db)
    with output_at(OUTPUT):
        app = AppTest.from_file(str(ROOT / "dashboard/app.py"), default_timeout=120).run()
        check_home(app, ledger)

    with TemporaryDirectory() as empty, output_at(empty):
        app.run()
        assert not app.exception and not app.dataframe
        assert any("Chưa có lần thực nghiệm hoàn chỉnh" in item.value for item in app.info)
        fixture = Path(empty) / path.name
        with closing(sqlite3.connect(fixture)) as db:
            columns = ledger.drop(columns=["status", "abs_error_vnd_kg"], errors="ignore")
            columns.head(0).to_sql("price_forecasts", db, index=False)
            app.run()
            assert any("Chưa có dự báo được phát hành" in message.value for message in app.info)
            columns.loc[columns.province.eq("GIA_LAI")].to_sql("price_forecasts", db, if_exists="append", index=False)
            app.selectbox[0].set_value("DAK_LAK").run()
            assert any("cho lựa chọn này" in message.value for message in app.info)
    print("PASS Trang duy nhất: dữ liệu thiếu, sổ rỗng và lựa chọn chưa có dự báo")


if __name__ == "__main__":
    check()
