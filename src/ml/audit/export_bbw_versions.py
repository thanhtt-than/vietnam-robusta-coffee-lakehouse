"""Export the earliest verifiable system observation of each BBW record version."""

import argparse
import csv
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile

PREFIX = "bronze/coffee_prices/source=bbw_coffee/"
PROVINCES = {"DAK_LAK", "DAK_NONG", "GIA_LAI", "LAM_DONG"}
FIELDS = (
    "province", "observation_date", "price_vnd_kg", "version_sha256",
    "first_seen_at_utc", "timestamp_source", "object_key",
    "series_code", "currency", "unit",
)


def read_object(client, bucket, key):
    response = client.get_object(bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def collect_versions(client, bucket):
    versions = {}
    for item in client.list_objects(bucket, prefix=PREFIX, recursive=True):
        if not item.object_name.endswith("/metadata.json"):
            continue
        metadata = json.loads(read_object(client, bucket, item.object_name))
        if metadata.get("status") != "success":
            continue
        key = metadata["raw_object_key"]
        expected_prefix = item.object_name.removesuffix("metadata.json") + "raw/"
        if not key.startswith(expected_prefix):
            raise ValueError(f"Unexpected raw object key in {item.object_name}")
        raw = read_object(client, bucket, key)
        if hashlib.sha256(raw).hexdigest() != metadata["sha256"]:
            raise ValueError(f"Raw object checksum mismatch: {key}")

        source_metadata = metadata.get("source_metadata") or {}
        captured = source_metadata.get("response_seen_at_utc")
        timestamp = datetime.fromisoformat(captured or metadata["ingested_at_utc"])
        if timestamp.utcoffset() is None:
            raise ValueError(f"Missing timezone in {item.object_name}")
        seen_at = timestamp.astimezone(timezone.utc).isoformat(timespec="microseconds")
        timestamp_source = "API_RESPONSE" if captured else "BRONZE_INGESTION"

        for record in json.loads(raw)["data"]:
            if record.get("product") != "COFFEE" or record.get("region") not in PROVINCES:
                continue
            canonical = json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
            version = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            row = (
                record["region"], record["quote_date_vn"], record["price"], version,
                seen_at, timestamp_source, key,
                record.get("series_code"), record.get("currency"), record.get("unit"),
            )
            previous = versions.get(version)
            if previous is None or (seen_at, key) < (previous[4], previous[6]):
                versions[version] = row
    if not versions:
        raise ValueError(f"No verifiable BBW coffee versions under {PREFIX}")
    return sorted(versions.values())


def main():
    from src.bronze.minio_client import get_bucket_name, get_minio_client

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    rows = collect_versions(get_minio_client(), get_bucket_name())
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="", dir=args.output.parent, delete=False
    ) as output:
        temporary_path = Path(output.name)
        try:
            writer = csv.writer(output)
            writer.writerow(FIELDS)
            writer.writerows(rows)
            output.close()
            temporary_path.replace(args.output)
        finally:
            output.close()
            temporary_path.unlink(missing_ok=True)
    print(f"BBW versions: {len(rows)} -> {args.output}")


if __name__ == "__main__":
    main()
