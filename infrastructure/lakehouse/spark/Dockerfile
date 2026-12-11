# Spark image plus the Python libraries the Airflow DAG runs inside tlcn-spark
# (ingestion scripts, factor_forecast, compare_models).
FROM apache/spark:3.5.1-scala2.12-java17-python3-ubuntu

USER root
RUN pip install --no-cache-dir \
        requests beautifulsoup4 minio python-dotenv openpyxl \
        "pandas>=2.1,<3" "numpy<2.3" "pyarrow>=15" scipy \
        scikit-learn lightgbm xgboost statsmodels \
    && pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu
USER spark
