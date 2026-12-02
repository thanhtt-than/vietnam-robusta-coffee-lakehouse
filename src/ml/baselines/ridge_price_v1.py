import numpy as np
import pandas as pd
from sklearn.linear_model import Ridge
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

DATASET = "src/ml/datasets/price_dataset_v1.csv"

FEATURES = [
    "price_vnd_kg",
    "lag_1",
    "lag_7",
    "rolling_mean_7",
    "rolling_std_7",
]

VALIDATION_START = pd.Timestamp("2026-01-01")
TEST_START = pd.Timestamp("2026-07-01")
TEST_END = pd.Timestamp("2026-10-07")

df = pd.read_csv(
    DATASET,
    parse_dates=[
        "observation_date",
        "target_date_h1",
        "target_date_h7",
    ],
)

df = df.dropna(subset=FEATURES).copy()
df = df.sort_values(["province_code", "observation_date"])

def evaluate(actual, predicted):
    actual = np.asarray(actual, dtype=float)
    predicted = np.asarray(predicted, dtype=float)

    error = actual - predicted
    mae = np.mean(np.abs(error))
    rmse = np.sqrt(np.mean(error ** 2))

    denominator = np.abs(actual) + np.abs(predicted)
    smape = np.mean(
        np.divide(
            200 * np.abs(error),
            denominator,
            out=np.zeros_like(error),
            where=denominator != 0,
        )
    )

    return mae, rmse, smape


results = []

for horizon in [1, 7]:
    target = f"target_h{horizon}"
    target_date = f"target_date_h{horizon}"

    for province, province_df in df.groupby("province_code"):
        province_df = province_df.copy()

        evaluation = province_df.loc[
            (province_df["observation_date"] >= VALIDATION_START)
            & (province_df["observation_date"] <= TEST_END)
            & province_df[target].notna()
            & province_df[target_date].notna()
        ].copy()

        predictions = []

        for month, month_df in evaluation.groupby(
            evaluation["observation_date"].dt.to_period("M")
        ):
            cutoff = month.start_time

            train = province_df.loc[
                (province_df["observation_date"] < cutoff)
                & (province_df[target_date] < cutoff)
                & province_df[target].notna()
            ].copy()

            if len(train) < 30:
                raise ValueError(
                    f"Insufficient training data: "
                    f"{province} H{horizon} {month}"
                )

            model = Pipeline([
                ("scaler", StandardScaler()),
                ("ridge", Ridge(alpha=10.0)),
            ])

            model.fit(train[FEATURES], train[target])

            month_df = month_df.copy()
            month_df["prediction"] = model.predict(
                month_df[FEATURES]
            )

            month_df["train_rows"] = len(train)
            predictions.append(month_df)

        evaluated = pd.concat(predictions, ignore_index=True)

        evaluated["split"] = np.where(
            evaluated["observation_date"] < TEST_START,
            "validation",
            "test",
        )

        for split, subset in evaluated.groupby("split"):
            mae, rmse, smape = evaluate(
                subset[target],
                subset["prediction"],
            )

            results.append({
                "horizon": f"H{horizon}",
                "split": split,
                "province": province,
                "rows": len(subset),
                "mae_vnd_kg": round(mae, 2),
                "rmse_vnd_kg": round(rmse, 2),
                "smape_pct": round(smape, 3),
            })

result_df = pd.DataFrame(results)

print("=== ML1 RIDGE WALK FORWARD V1 ===")
print(
    result_df.sort_values(
        ["horizon", "split", "province"]
    ).to_string(index=False)
)

print("=== VALIDATION COUNTS ===")
print(
    result_df.groupby(["horizon", "split"])["rows"].sum()
)

assert len(result_df) == 16
assert (result_df["rows"] > 0).all()
assert np.isfinite(
    result_df[["mae_vnd_kg", "rmse_vnd_kg", "smape_pct"]].to_numpy()
).all()

print("ML1_RIDGE_WALK_FORWARD_V1_PASSED")
