import numpy as np
import pandas as pd

DATASET = "src/ml/datasets/price_dataset_v1.csv"

df = pd.read_csv(
    DATASET,
    parse_dates=[
        "observation_date",
        "target_date_h1",
        "target_date_h7",
    ],
)

required_features = [
    "lag_7",
    "rolling_mean_7",
    "rolling_std_7",
]

df = df.dropna(subset=required_features).copy()

df["split"] = np.select(
    [
        df["observation_date"] < "2026-01-01",
        df["observation_date"] < "2026-07-01",
    ],
    ["train_candidate", "validation"],
    default="test",
)

def evaluate(actual, predicted):
    actual = np.asarray(actual, dtype=float)
    predicted = np.asarray(predicted, dtype=float)

    errors = actual - predicted

    mae = np.mean(np.abs(errors))
    rmse = np.sqrt(np.mean(errors ** 2))

    denominator = np.abs(actual) + np.abs(predicted)
    smape = np.mean(
        np.divide(
            200 * np.abs(errors),
            denominator,
            out=np.zeros_like(errors),
            where=denominator != 0,
        )
    )

    return mae, rmse, smape


results = []

for horizon in [1, 7]:
    target = f"target_h{horizon}"
    target_date = f"target_date_h{horizon}"

    for split in ["validation", "test"]:
        subset = df.loc[
            (df["split"] == split)
            & df[target].notna()
            & df[target_date].notna()
            & (df["observation_date"] <= pd.Timestamp("2026-10-07"))
        ].copy()

        # Naive: gia du bao bang gia tai ngay quan sat.
        subset["prediction"] = subset["price_vnd_kg"]

        for province, group in subset.groupby("province_code"):
            mae, rmse, smape = evaluate(
                group[target],
                group["prediction"],
            )

            results.append({
                "horizon": f"H{horizon}",
                "split": split,
                "province": province,
                "rows": len(group),
                "mae_vnd_kg": round(mae, 2),
                "rmse_vnd_kg": round(rmse, 2),
                "smape_pct": round(smape, 3),
            })

result_df = pd.DataFrame(results)

print("=== ML1 NAIVE BASELINE V1 ===")
print(result_df.to_string(index=False))

print("=== VALIDATION COUNTS ===")
print(result_df.groupby(["horizon", "split"])["rows"].sum())

assert len(result_df) == 16
assert (result_df["rows"] > 0).all()
assert np.isfinite(
    result_df[["mae_vnd_kg", "rmse_vnd_kg", "smape_pct"]].to_numpy()
).all()

print("ML1_NAIVE_BASELINE_V1_PASSED")
