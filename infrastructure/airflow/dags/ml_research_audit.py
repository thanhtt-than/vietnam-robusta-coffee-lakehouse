"""Manual ML evidence refresh. The published forecast workflow has a separate gate."""

from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

SETUP = """
set -euo pipefail
cd "${ROBUSTA_ML_PROJECT_ROOT:?Set ROBUSTA_ML_PROJECT_ROOT to the ML checkout}"
test -f docs/ml/customs-release-evidence.csv
mkdir -p output/ml
"""

with DAG(
    dag_id="robusta_ml_research_audit",
    start_date=datetime(2026, 11, 22, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["robusta", "ml", "research"],
) as dag:
    audit_point_in_time = BashOperator(
        task_id="audit_point_in_time",
        bash_command=SETUP + """
temp=$(mktemp output/ml/.availability.XXXXXX)
trap 'rm -f "$temp"' EXIT
as_of=${ROBUSTA_ML_SCORING_AS_OF:-$(date -u +%Y-%m-%dT%H:%M:%S+00:00)}
python -m src.ml.audit.check_export_availability --catalog docs/ml/customs-release-evidence.csv --predictions output/ml/additional_sensitivity/predictions.csv --scoring-as-of "$as_of" --baseline-cohort docs/ml/ml3-scoring-cohort-v1.json > "$temp"
mv "$temp" output/ml/ml3_availability_coverage.json
""",
    )
    audit_model_outputs = BashOperator(
        task_id="audit_model_outputs",
        bash_command=SETUP + """
temp=$(mktemp output/ml/.diagnostics.XXXXXX)
trap 'rm -f "$temp"' EXIT
python -m src.ml.audit.summarize_experiments --predictions output/ml/additional_sensitivity/predictions.csv > "$temp"
mv "$temp" output/ml/experiment_diagnostics.json
""",
    )
    verify_dashboard_artifacts = BashOperator(
        task_id="verify_dashboard_artifacts",
        bash_command=SETUP + """
python -m json.tool output/ml/ml3_availability_coverage.json >/dev/null
python -m json.tool output/ml/experiment_diagnostics.json >/dev/null
echo ROBUSTA_ML_RESEARCH_ARTIFACTS_READY
""",
    )
    [audit_point_in_time, audit_model_outputs] >> verify_dashboard_artifacts
