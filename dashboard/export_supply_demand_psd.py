"""Build the dashboard supply-demand export from a local USDA PSD coffee CSV."""

import argparse
import hashlib
import json
from pathlib import Path

import pandas as pd

SUFFIX = "_thousand_bags_60kg"
ATTRIBUTES = {
    "020": "beginning_stocks", "028": "production", "029": "arabica_production",
    "053": "robusta_production", "056": "other_production", "057": "imports",
    "058": "bean_imports", "075": "roast_ground_imports", "082": "soluble_imports",
    "086": "total_supply", "088": "exports", "090": "bean_exports", "107": "roast_ground_exports",
    "114": "soluble_exports", "125": "domestic_consumption", "141": "roast_ground_domestic_consumption",
    "154": "soluble_domestic_consumption", "176": "ending_stocks", "178": "total_distribution",
}
KEY = ["Country_Code", "Market_Year", "Attribute_ID"]


def build(source):
    raw = pd.read_csv(source, dtype=str, encoding="utf-8-sig")
    data = raw.loc[raw.Commodity_Code.eq("0711100") & raw.Unit_ID.eq("02")
                   & raw.Attribute_ID.isin(ATTRIBUTES)].copy()
    if data.empty or data[[*KEY, "Country_Name", "Value"]].isna().any().any() or data.duplicated(KEY).any():
        raise ValueError("Empty PSD data, missing fields or duplicate country/year/attribute keys")
    data["Market_Year"] = pd.to_numeric(data.Market_Year, errors="raise").astype(int)
    if data.duplicated(KEY).any():
        raise ValueError("Duplicate keys after normalizing market year")
    if data.groupby(KEY[:2]).Country_Name.nunique().gt(1).any():
        raise ValueError("Multiple country names for the same country/year")
    data["Value"] = pd.to_numeric(data.Value, errors="raise")
    if data.Value.isin([float("inf"), float("-inf")]).any() or data.Value.lt(0).any():
        raise ValueError("Invalid quantity")
    frame = data.pivot(index=KEY[:2], columns="Attribute_ID", values="Value").reindex(columns=ATTRIBUTES)
    frame = frame.rename(columns={code: name + SUFFIX for code, name in ATTRIBUTES.items()}).rename_axis(columns=None)
    frame["country_name"] = data.groupby(KEY[:2]).Country_Name.first()
    frame["quality_status"] = frame.isna().any(axis=1).map({True: "REVIEW", False: "PASS"})
    frame["robusta_production_share_pct"] = (
        100 * frame["robusta_production" + SUFFIX] / frame["production" + SUFFIX].where(lambda s: s.gt(0))
    )
    frame["stock_to_use_pct"] = (
        100 * frame["ending_stocks" + SUFFIX] / frame["total_distribution" + SUFFIX].where(lambda s: s.gt(0))
    )
    frame["supply_demand_balance" + SUFFIX] = frame["total_supply" + SUFFIX] - frame["total_distribution" + SUFFIX]
    frame.loc[frame["supply_demand_balance" + SUFFIX].abs().gt(0.001), "quality_status"] = "REVIEW"
    frame = frame.reset_index().rename(columns={"Country_Code": "country_code", "Market_Year": "market_year"})
    return frame, len(raw), len(data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    frame, raw_count, retained = build(args.source)
    args.output.mkdir(parents=True, exist_ok=False)
    path = args.output / "supply_demand.parquet"
    frame.to_parquet(path, index=False)
    pd.testing.assert_frame_equal(frame, pd.read_parquet(path))
    manifest = dict(source=str(args.source), sha256=hashlib.sha256(args.source.read_bytes()).hexdigest(),
                    input_rows=raw_count, retained_rows=retained, output_rows=len(frame),
                    commodity_code="0711100", unit="thousand 60 kg bags", country_codes=frame.country_code.nunique(),
                    market_year_min=int(frame.market_year.min()), market_year_max=int(frame.market_year.max()))
    (args.output / "_source.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(manifest, ensure_ascii=False))


if __name__ == "__main__":
    main()
