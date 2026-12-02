"""Audit and reproduce the offline national coffee export sensitivity experiment."""

import argparse
import csv
import hashlib
from pathlib import Path

import numpy as np
import pandas as pd

from src.ml.audit.check_export_availability import (
    VN_TIME, archived_values, read_catalog, scoring_coverage,
)
from src.ml.baselines.additional_sensitivity import (
    EXPORT_HOLDOUT_START, backtest, export_tasks, read_national_trade,
)

START = pd.Timestamp("2024-01-01")
AUDIT_CUTOFF = pd.Timestamp("2026-11-24", tz=VN_TIME)
KEYS = ["entity", "target", "horizon", "origin"]


def source_manifest(directory, trade, catalog, legacy):
    evidence = pd.read_csv(catalog, keep_default_na=False)
    evidence = evidence.loc[evidence.market_code.eq("ALL_MARKETS")].copy()
    records = []

    def add(path, role, months, raw_rows, units, **metadata):
        records.append(dict(path=path.as_posix(), role=role, sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                            first_month=min(months), last_month=max(months), rows=len(months),
                            source_rows=raw_rows, units=units, **metadata))

    for path in sorted(directory.glob("*.csv")):
        if "trị giá và mặt hàng xuất khẩu" not in path.name.casefold():
            continue
        months = trade.loc[str(int(path.stem[-4:]))].index.strftime("%Y-%m")
        with path.open(encoding="utf-8-sig", newline="") as source:
            raw_rows = sum(1 for row in csv.reader(source) if any(cell.strip() for cell in row))
        add(path, "TRAIN_AND_SCORE_SNAPSHOT", months, raw_rows, "tonnes; thousand USD",
            version="PROJECT_SNAPSHOT", publication_status="UNVERIFIED", publication_date="")
    add(catalog, "RELEASE_EVIDENCE", evidence.report_month, len(evidence), "tonnes; USD",
        version="LOCAL_CATALOG", publication_status="IN_PER_MONTH_CATALOG")
    for name, rows in evidence.loc[evidence.attachment_local_path.ne("")].groupby("attachment_local_path"):
        add(catalog.parent / name, "ARCHIVED_RELEASE_AUDIT_ONLY", rows.report_month, None,
            "tonnes; thousand USD", version=Path(name).stem,
            publication_status=";".join(sorted(set(rows.matched_publication_date_status))),
            publication_date=";".join(sorted(set(rows.matched_publication_date))))
    old = pd.read_csv(legacy, parse_dates=["origin"])
    legacy_rows = len(old)
    old = old.loc[old.entity.eq("VN")].copy()
    months = (old.origin.dt.to_period("M") + old.horizon).astype(str)
    add(legacy, "LEGACY_VN_REPRODUCTION_CHECK", months, legacy_rows, "tonnes; thousand USD",
        version="LEGACY_SENSITIVITY_ONLY", publication_status="ASSUMED_M_PLUS_2")
    return pd.DataFrame(records), evidence, old


def evaluate(directory, last_month):
    predictions, coverage = [], []
    for entity, target, horizon, frame, features, baseline, start in export_tasks(directory):
        month = pd.DateOffset(months=horizon)
        data = backtest(entity, target, horizon, frame, features, baseline, start)
        # Some validation origins have targets whose assumed release is at or after Test start.
        data["split"] = np.where(data.origin.lt(EXPORT_HOLDOUT_START), "validation", "test")
        data = data.loc[data.split.eq("test") | data.target_available.lt(EXPORT_HOLDOUT_START)].copy()
        data["target_month"] = data.origin + month
        data["reference_month"] = data.origin + pd.DateOffset(months=horizon - 12)
        if not data.last_train_label_available.lt(data.cutoff).all():
            raise ValueError("Unavailable training label")
        for lag in (2, 3, 12, 12 - horizon):
            available = data.origin + pd.DateOffset(months=2 - lag)
            if not available.le(data.origin).all():
                raise ValueError("Unavailable feature")
        predictions.append(data)
        for split, a, b in (("validation", START, EXPORT_HOLDOUT_START - pd.DateOffset(months=1)),
                            ("test", EXPORT_HOLDOUT_START, last_month)):
            dates = pd.date_range(a, b, freq="MS")
            scored = set(data.loc[data.split.eq(split), "origin"])
            for origin in dates:
                target_month = origin + month
                reason = "SCORED" if origin in scored else (
                    "TARGET_MONTH_MISSING" if target_month > last_month else
                    "VALIDATION_LABEL_NOT_AVAILABLE_BEFORE_TEST" if split == "validation" else "UNSCORABLE")
                coverage.append(dict(target=target, horizon=horizon, split=split, origin=origin,
                                     target_month=target_month, status=reason))
    return pd.concat(predictions, ignore_index=True), pd.DataFrame(coverage)


def summarize(predictions, coverage):
    results = []
    for (target, horizon), group in predictions.groupby(["target", "horizon"]):
        validation = group.loc[group.split.eq("validation")]
        models = ["baseline", "candidate"]
        selected = min(models, key=lambda model: (validation[model] - validation.actual).abs().mean())
        for split, rows in group.groupby("split"):
            planned = len(coverage.loc[coverage.target.eq(target) & coverage.horizon.eq(horizon)
                                       & coverage.split.eq(split)])
            for model in models:
                error = rows[model] - rows.actual
                results.append(dict(entity="VN", target=target, horizon=horizon, split=split, model=model,
                                    selected_on_validation=selected, rows=len(rows), planned_rows=planned,
                                    coverage_pct=100 * len(rows) / planned, mae=error.abs().mean(),
                                    wape_pct=100 * error.abs().sum() / rows.actual.abs().sum(),
                                    bias=error.mean(), status="SENSITIVITY_ONLY"))
    return pd.DataFrame(results)


def audit_releases(catalog, origins):
    releases, _ = read_catalog(catalog)
    values = archived_values(catalog, releases)
    coverage = scoring_coverage(releases, origins, AUDIT_CUTOFF, values)
    rows = pd.DataFrame(coverage["by_forecast_origin"])
    for lag in (2, 3, 12):
        rows[f"lag_{lag}_verified"] = [
            any(stamp <= origin for stamp in releases.get((origin - pd.DateOffset(months=lag)).date(), []))
            for origin in pd.to_datetime(rows.forecast_origin)
        ]
    lag_columns = [f"lag_{lag}_verified" for lag in (2, 3, 12)]
    rows["ridge_inputs_and_actual_verified"] = rows.scorable & rows[lag_columns].all(axis=1)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("trade", "catalog", "legacy", "output"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    args = parser.parse_args()
    trade = read_national_trade(args.trade)
    if not trade.gt(0).all().all():
        raise ValueError("Nonpositive monthly trade value")
    manifest, evidence, old = source_manifest(args.trade, trade, args.catalog, args.legacy)
    monthly = trade.reset_index().assign(market_code="ALL_MARKETS", version="PROJECT_SNAPSHOT")
    monthly["report_month"] = monthly.month.dt.strftime("%Y-%m")
    monthly["assumed_available_at"] = monthly.month + pd.DateOffset(months=2)
    monthly["source_path"] = monthly.month.dt.year.map({
        int(Path(path).stem[-4:]): path
        for path in manifest.loc[manifest.role.eq("TRAIN_AND_SCORE_SNAPSHOT"), "path"]
    })
    if monthly.source_path.isna().any():
        raise ValueError("Missing project source mapping")
    catalog_snapshot = evidence[["report_month", "local_quantity_tonnes", "local_value_usd"]]
    matched = monthly.merge(catalog_snapshot, on="report_month", validate="one_to_one")
    if len(matched) != len(monthly) or len(matched) != len(catalog_snapshot):
        raise ValueError("Month mismatch between project and release catalog")
    np.testing.assert_array_equal(matched.quantity_tonnes, matched.local_quantity_tonnes.astype(int))
    np.testing.assert_array_equal(matched.value_usd_thousand * 1000, matched.local_value_usd.astype(int))
    predictions, coverage = evaluate(args.trade, trade.index.max())
    # Prove legacy VN export lineage on both prices and model outputs at all old origins,
    # including validation-boundary rows excluded from the new scored view.
    rebuilt = pd.concat([backtest(*task) for task in export_tasks(args.trade)], ignore_index=True)
    columns = ["actual", "baseline", "candidate", "target_available", "cutoff", "last_train_label_available"]
    for col in columns[3:]:
        old[col] = pd.to_datetime(old[col])
    pd.testing.assert_frame_equal(old.set_index(KEYS)[columns].sort_index(),
                                  rebuilt.set_index(KEYS)[columns].sort_index(), rtol=1e-8, atol=1e-7)
    origins = sorted({(row.horizon, row.origin.to_pydatetime().replace(tzinfo=VN_TIME))
                      for row in rebuilt.itertuples()})
    releases = audit_releases(args.catalog, origins)
    monthly_evidence = evidence[["report_month", "attachment_local_path", "matched_publication_date",
                                 "matched_publication_date_status", "verified_adjustment_date",
                                 "attachment_quantity_tonnes", "attachment_value_thousand_usd"]]
    outputs = dict(input_manifest=manifest, monthly_series=monthly, release_versions=monthly_evidence,
                   availability_audit=releases, predictions=predictions, origin_coverage=coverage,
                   metrics=summarize(predictions, coverage))
    args.output.mkdir(parents=True, exist_ok=True)
    for name, table in outputs.items():
        table.to_csv(args.output / f"{name}.csv", index=False)
    print(f"{len(monthly)} continuous months, {len(old)} legacy VN predictions reconciled")
    print(releases.groupby("horizon_months")[["scorable", "ridge_inputs_and_actual_verified"]].agg(["size", "sum"]))


if __name__ == "__main__":
    main()
