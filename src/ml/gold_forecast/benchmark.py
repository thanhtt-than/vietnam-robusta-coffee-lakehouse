"""Compare saved Robusta forecasts against the latest price available at issuance."""

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd

from .train import DAY, regressors

KEYS = ["split", "province", "issue_date", "target_date"]
BASELINE = "persistence"


def compare(prices, results, lead, input_digest):
    record = json.loads((results / "run.json").read_text(encoding="utf-8"))
    if record["lead_days"] != lead or record["sha256"]["prices.csv"] != input_digest:
        raise ValueError(f"Prices or horizon do not match the saved run: {results}")
    saved = pd.read_csv(results / "predictions_test_and_validation.csv",
                        parse_dates=["issue_date", "target_date"])
    if (saved[KEYS].isna().any().any() or saved.duplicated(KEYS + ["model"]).any()
            or set(saved.model) != set(regressors())
            or set(saved.split) != {"validation", "test"}
            or not (saved.target_date - saved.issue_date).eq(lead * DAY).all()
            or not np.isfinite(saved[["price", "prediction"]].to_numpy()).all()):
        raise ValueError(f"Invalid saved predictions: {results}")

    common = saved.groupby(KEYS, as_index=False).agg(
        price=("price", "first"), actual_count=("price", "nunique"),
        model_count=("model", "nunique"),
    )
    if not (common.actual_count.eq(1) & common.model_count.eq(len(regressors()))).all():
        raise ValueError(f"Saved models did not predict the same rows: {results}")
    history = prices.rename(columns={"date": "baseline_price_date", "price": "baseline_price"})
    # Use the same next-day price availability assumption as the training script.
    history["baseline_available"] = history.baseline_price_date + DAY
    paired = pd.merge_asof(
        common[KEYS + ["price"]].sort_values("issue_date"),
        history.sort_values("baseline_available"), by="province",
        left_on="issue_date", right_on="baseline_available", direction="backward",
    )
    paired = paired.merge(prices.rename(columns={"date": "target_date", "price": "gold_price"}),
                          on=["province", "target_date"], validate="many_to_one")
    if len(paired) != len(common) or not np.allclose(paired.price, paired.gold_price, rtol=0, atol=1e-8):
        raise ValueError(f"Actual prices do not match the saved predictions: {results}")
    coverage = (paired.assign(covered=paired.baseline_price.notna())
                .groupby(["split", "province"], as_index=False)
                .agg(total_rows=("price", "size"), paired_rows=("covered", "sum")))
    paired = paired.dropna(subset=["baseline_price"])
    if set(paired.split) != {"validation", "test"}:
        raise ValueError(f"No eligible baseline prices for a split: {results}")
    provenance = paired[KEYS + ["baseline_price_date", "baseline_available"]]
    saved = saved.merge(provenance, on=KEYS, validate="many_to_one")
    baseline = paired[KEYS + ["price", "baseline_price_date", "baseline_available"]].assign(
        model=BASELINE, prediction=paired.baseline_price,
    )
    all_rows = pd.concat([saved, baseline], ignore_index=True)
    all_rows["error"] = all_rows.prediction - all_rows.price
    return all_rows, coverage


def compute_scores(rows):
    scoring = pd.concat([rows, rows.assign(province="ALL")], ignore_index=True)
    scored = (scoring.assign(abs_error=scoring.error.abs(), squared=scoring.error.pow(2))
              .groupby(["split", "province", "model"], as_index=False)
              .agg(rows=("price", "size"), mae=("abs_error", "mean"),
                   mse=("squared", "mean"), bias=("error", "mean"),
                   total_error=("abs_error", "sum"), total_price=("price", "sum")))
    scored["rmse"] = np.sqrt(scored.pop("mse"))
    scored["wape_pct"] = 100 * scored.pop("total_error") / scored.pop("total_price")
    reference = scored.loc[scored.model == BASELINE, ["split", "province", "mae"]]
    scored = scored.merge(reference.rename(columns={"mae": "baseline_mae"}), on=["split", "province"])
    scored["mae_improvement_pct"] = 100 * (1 - scored.mae / scored.baseline_mae.replace(0, np.nan))
    return scored


def plot_test(rows, lead, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt

    test = rows.loc[rows.split == "test"].sort_values("target_date")
    provinces = sorted(test.province.unique())
    names = {BASELINE: "Naive", "ridge": "Ridge", "random_forest": "Random Forest",
             "gradient_boosting": "Histogram Gradient Boosting"}
    fig, axes = plt.subplots(len(provinces), 2, figsize=(14, 3.2 * len(provinces)), squeeze=False)
    for province, (prices_axis, error_axis) in zip(provinces, axes):
        frame = test.loc[test.province == province]
        actual = frame.drop_duplicates("target_date")
        prices_axis.plot(actual.target_date, actual.price, color="black", label="Giá thực", linewidth=2)
        for model, group in frame.groupby("model"):
            line, = prices_axis.plot(group.target_date, group.prediction, label=names[model], alpha=.82)
            error_axis.plot(group.target_date, group.error, color=line.get_color(), alpha=.82)
        prices_axis.set_title(f"{province} · Giá")
        error_axis.set_title(f"{province} · Sai số có dấu")
        error_axis.axhline(0, color=".4", linewidth=.8)
        for axis in (prices_axis, error_axis):
            axis.set_ylabel("đ/kg")
            locator = mdates.AutoDateLocator(minticks=3, maxticks=6)
            axis.xaxis.set_major_locator(locator)
            axis.xaxis.set_major_formatter(mdates.ConciseDateFormatter(locator))
            axis.grid(axis="y", alpha=.2)
    handles, labels = axes[0, 0].get_legend_handles_labels()
    fig.suptitle(f"Dự báo giá Robusta +{lead} ngày · Tập test", y=.99)
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(.5, .964), ncol=len(labels))
    fig.tight_layout(rect=(0, 0, 1, .92), pad=1.6)
    fig.savefig(output, dpi=160)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Use a new output directory.")

    price_file = args.inputs / "prices.csv"
    prices = pd.read_csv(price_file, parse_dates=["date"])[["date", "province", "price"]]
    if (prices.empty or prices.isna().any().any() or prices.duplicated(["date", "province"]).any()
            or not np.isfinite(prices.price.to_numpy()).all() or not prices.price.gt(0).all()):
        raise ValueError("Invalid Gold prices.")
    digest = hashlib.sha256(price_file.read_bytes()).hexdigest()
    comparisons = {lead: compare(prices, args.run / f"lead_{lead}d", lead, digest) for lead in (1, 7)}
    args.output.mkdir(parents=True, exist_ok=False)
    summaries = []
    for lead, (rows, coverage) in comparisons.items():
        scores = compute_scores(rows).assign(lead_days=lead)
        summaries.append(scores)
        coverage.to_csv(args.output / f"coverage_{lead}d.csv", index=False)
        rows.assign(lead_days=lead).to_csv(args.output / f"predictions_{lead}d.csv", index=False)
        plot_test(rows, lead, args.output / f"test_{lead}d.png")
    summary = pd.concat(summaries, ignore_index=True)
    summary.to_csv(args.output / "benchmark_scores.csv", index=False)
    print(summary.loc[summary.province == "ALL"].round(2).to_string(index=False))
    print("GOLD_BENCHMARK_PASSED:", args.output)


if __name__ == "__main__":
    main()
