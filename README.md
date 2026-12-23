# ☕ Vietnam Robusta Coffee Lakehouse

Hệ thống **Data Lakehouse** thu thập, chuẩn hóa và phân tích giá cà phê Robusta ở Tây Nguyên, kèm mô hình **dự báo giá ngắn hạn** được học lại mỗi ngày và một **dashboard** tiếng Việt để theo dõi thị trường.

![Python](https://img.shields.io/badge/Python-3.10-3776AB?logo=python&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Iceberg](https://img.shields.io/badge/Apache%20Iceberg-1.10-4E8EE9)
![Nessie](https://img.shields.io/badge/Project%20Nessie-0.108-6E40C9)
![MinIO](https://img.shields.io/badge/MinIO-S3-C72E49?logo=minio&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4-017CEE?logo=apacheairflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-%E2%89%A51.52-FF4B4B?logo=streamlit&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

> Đồ án Tiểu luận chuyên ngành. Báo cáo đầy đủ (139 trang) nằm ở [`docs/report/Bao_cao_Robusta_Lakehouse_v5.docx`](docs/report/Bao_cao_Robusta_Lakehouse_v5.docx).

![Dashboard dự báo giá](docs/images/dashboard_forecast.png)

## Mục lục

- [Giới thiệu](#giới-thiệu)
- [Tính năng chính](#tính-năng-chính)
- [Kiến trúc](#kiến-trúc)
- [Nguồn dữ liệu](#nguồn-dữ-liệu)
- [Mô hình dự báo và kết quả](#mô-hình-dự-báo-và-kết-quả)
- [Cấu trúc thư mục](#cấu-trúc-thư-mục)
- [Cài đặt](#cài-đặt)
- [Cách sử dụng](#cách-sử-dụng)
- [Kiểm thử](#kiểm-thử)
- [Hạn chế](#hạn-chế)

## Giới thiệu

Giá cà phê Robusta nội địa thay đổi mỗi ngày và chịu ảnh hưởng của giá sàn London (ICE), tỷ giá USD/VND, thời tiết và cung cầu thế giới. Dữ liệu này nằm rải rác ở nhiều website, mỗi nơi một định dạng, và một số nơi còn sửa lại giá sau khi đã công bố.

Đồ án xây dựng một pipeline tự động:

1. **Thu thập** dữ liệu từ nhiều nguồn và lưu nguyên bản vào MinIO.
2. **Chuẩn hóa** qua ba tầng Bronze → Silver → Gold (kiến trúc Medallion) trên bảng Apache Iceberg, quản lý phiên bản bằng Project Nessie.
3. **Dự báo** giá thu mua theo tỉnh cho phiên kế tiếp và sau 7 phiên; mô hình được học lại mỗi ngày.
4. **Hiển thị** trên dashboard Streamlit: giá, dự báo, khoảng giá rủi ro, truyền dẫn giá London và tỷ giá, thời tiết, cung cầu, xuất khẩu.

Toàn bộ quy trình chạy hằng ngày lúc **07:00 (giờ Việt Nam)** bằng một DAG Apache Airflow gồm 51 tác vụ.

## Tính năng chính

- **Thu thập tự động** giá cà phê 4 tỉnh Tây Nguyên (Đắk Lắk, Đắk Nông, Gia Lai, Lâm Đồng), giá London, tỷ giá, thời tiết và giá xăng dầu.
- **Lưu đủ lịch sử phiên bản báo giá**: mỗi lần lấy lại giá đều được lưu, tầng Silver chọn bản mới nhất, nên khi nguồn sửa giá thì dữ liệu tự cập nhật.
- **Kiểm soát chất lượng** giữa các tầng: kiểm tra khóa trùng, giá ngoài khoảng hợp lệ, xung đột giữa các nguồn.
- **So sánh 5 mô hình** (Naive, ARIMA, Ridge‑ECM, XGBoost, LSTM) bằng kiểm tra cuốn chiếu (walk‑forward) và kiểm định Diebold–Mariano; mô hình tốt nhất cho từng kỳ hạn được chọn tự động.
- **Dự báo khoảng giá** 1–4 tuần và xác suất giá giảm.
- **Sổ ghi dự báo** (forecast ledger): lưu mọi dự báo đã phát hành để chấm điểm khi có giá thật.
- **Phân tích lựa chọn đặc trưng**: kiểm chứng việc thêm thời tiết và giá xăng dầu có làm dự báo tốt hơn hay không.
- **Dashboard 12 trang** tiếng Việt, định dạng số và ngày kiểu Việt Nam.

## Kiến trúc

```mermaid
flowchart LR
    subgraph SRC[Nguồn dữ liệu]
        A1[BBW / chocaphe<br/>giá cà phê, xăng dầu]
        A2[giacaphe.com<br/>giá London]
        A3[Google Finance<br/>USD/VND]
        A4[Open-Meteo<br/>thời tiết]
        A5[CSV lịch sử<br/>London, GSO, USDA PSD]
    end

    subgraph LH[Lakehouse: MinIO + Iceberg + Nessie]
        B[(Bronze<br/>dữ liệu gốc)]
        S[(Silver<br/>chuẩn hóa, khử trùng)]
        G[(Gold<br/>dimension, fact, data mart)]
    end

    SRC -->|Python ingest| B
    B -->|Spark| S
    S -->|Spark| G
    G -->|xuất Parquet| P[dashboard/data]
    P --> ML[Dự báo<br/>compare_models<br/>factor_forecast]
    ML --> D[Dashboard<br/>Streamlit]
    P --> D

    AF{{Airflow DAG<br/>07:00 hằng ngày}} -.điều phối.-> B & S & G & ML
```

| Thành phần                  | Vai trò                                                | Container                         |
| --------------------------- | ------------------------------------------------------ | --------------------------------- |
| MinIO                       | Lưu trữ đối tượng (S3) cho dữ liệu gốc và file Iceberg | `tlcn-minio-test` (alias `minio`) |
| Apache Iceberg              | Định dạng bảng cho Bronze, Silver, Gold                | (thư viện trong Spark)            |
| Project Nessie + PostgreSQL | Catalog Iceberg, quản lý phiên bản                     | `tlcn-nessie`, `tlcn-nessie-db`   |
| Apache Spark 3.5            | Biến đổi dữ liệu, chạy script thu thập và mô hình      | `tlcn-spark`                      |
| Apache Airflow 3.4          | Lập lịch và điều phối DAG                              | `tlcn-airflow-v3-*`               |
| Streamlit                   | Dashboard                                              | chạy trên máy host                |

**Các nhóm tác vụ trong DAG `tlcn_full_lakehouse_pipeline`:**

```mermaid
flowchart LR
    p[preflight] --> i[source_ingestion] --> b[bronze_iceberg] --> s[silver_transformations]
    s --> gd[gold_dimensions] --> gf[gold_facts] --> gm[gold_data_marts] --> dm[dashboard_marts] --> ff[factor_forecast]
```

## Nguồn dữ liệu

| Dữ liệu                             | Nguồn                                                                             | Tần suất           |
| ----------------------------------- | --------------------------------------------------------------------------------- | ------------------ |
| Giá cà phê nhân xô theo tỉnh        | [BBW / chocaphe](https://bbw.vn)                                                  | Hằng ngày          |
| Giá Robusta London (ICE)            | CSV lịch sử + [giacaphe.com](https://giacaphe.com)                                | Hằng ngày          |
| Tỷ giá USD/VND                      | CSV lịch sử + Google Finance                                                      | Hằng ngày          |
| Thời tiết (mưa, nhiệt độ) theo tỉnh | [Open‑Meteo](https://open-meteo.com)                                              | Hằng ngày          |
| Giá xăng dầu                        | BBW; lịch sử từ 2019 cào từ thông cáo [Petrolimex](https://www.petrolimex.com.vn) | Theo kỳ điều chỉnh |
| Xuất khẩu cà phê theo tháng         | Tổng cục Thống kê (CSV)                                                           | Hằng tháng         |
| Cung cầu thế giới                   | USDA PSD                                                                          | Hằng năm           |

> **Lưu ý về BBW:** khi lấy giá của ngày D ngay trong ngày D (trước khoảng buổi trưa), BBW trả về giá của ngày D−1 nhưng gắn nhãn ngày D. Vì vậy lần chạy hằng ngày chỉ lấy đến **hôm qua** và lấy lại 3 ngày gần nhất mỗi lần.

## Mô hình dự báo và kết quả

Mô hình dự báo **mức thay đổi** của giá so với giá gần nhất, dựa trên giá nội địa, giá London quy đổi ra VND và độ lệch giữa hai giá này so với trung bình 60 phiên.

| Mô hình   | Ý tưởng                                              |
| --------- | ---------------------------------------------------- |
| Naive     | Giữ nguyên giá gần nhất (mốc so sánh)                |
| ARIMA     | Mô hình chuỗi thời gian, chọn bậc theo AIC           |
| Ridge‑ECM | Hồi quy Ridge dạng hiệu chỉnh sai số theo giá London |
| XGBoost   | Cây tăng cường trên cùng bộ đặc trưng                |
| LSTM      | Mạng hồi quy trên chuỗi 20 phiên                     |

**Kết quả trên dữ liệu 2026 (chưa dùng khi chọn mô hình), MAE đơn vị đ/kg:**

| Mô hình       | Phiên kế tiếp | So với Naive           | Sau 7 phiên | So với Naive     |
| ------------- | ------------- | ---------------------- | ----------- | ---------------- |
| Naive         | 743           | —                      | 2.110       | —                |
| ARIMA         | 743           | 0%                     | 2.110       | 0%               |
| **Ridge‑ECM** | **466**       | **−37,3%** (p < 0,001) | 2.123       | +0,6%            |
| XGBoost       | 468           | −37,0%                 | 2.030       | −3,8% (p = 0,09) |
| LSTM          | 478           | −35,8%                 | 2.299       | +9,0%            |

- **Phiên kế tiếp:** dùng Ridge‑ECM, sai số giảm khoảng 37% so với giữ nguyên giá.
- **Sau 7 phiên:** không mô hình nào tốt hơn Naive một cách có ý nghĩa thống kê trên giai đoạn chọn mô hình 2023–2025, nên hệ thống giữ Naive.
- **Thời tiết và giá xăng dầu** đã được thử thêm vào mô hình và bị loại vì không cải thiện dự báo (chi tiết trên trang _Lựa chọn đặc trưng_ của dashboard).

![Sai số theo năm](docs/images/mae_by_year.png)

![Trang lựa chọn đặc trưng](docs/images/dashboard_features.png)

## Cấu trúc thư mục

```text
.
├── dashboard/                 # Ứng dụng Streamlit (app.py) và các trang
│   ├── data/                  # Data mart xuất ra Parquet cho dashboard
│   └── export_marts.py        # Xuất mart Gold từ Iceberg ra Parquet
├── docs/
│   ├── ml/                    # Ghi chép thực nghiệm mô hình
│   └── report/                # Báo cáo đồ án (.docx)
├── infrastructure/
│   ├── airflow-v3/            # Docker Compose + DAG Airflow
│   ├── lakehouse/             # Docker Compose Spark + Nessie
│   ├── iceberg/jars/          # Thư viện Iceberg cho Spark
│   └── minio/data/            # Dữ liệu MinIO
├── src/
│   ├── bronze/                # Script thu thập dữ liệu (ingest_*, crawl_*)
│   ├── silver/  iceberg/      # Biến đổi Bronze → Silver và các bảng Iceberg
│   ├── gold/marts/            # Dựng data mart tầng Gold
│   └── ml/                    # So sánh mô hình, dự báo, sổ ghi dự báo
├── tests/                     # Kiểm thử pytest
└── output/                    # Kết quả chạy (không đưa lên git)
```

## Cài đặt

### Yêu cầu

- Docker Desktop (khuyến nghị ≥ 8 GB RAM cho Docker)
- Python 3.10+ trên máy host để chạy dashboard
- Windows 10/11 nếu muốn chạy crawler giá xăng dầu Petrolimex (dùng OCR có sẵn của Windows)

### 1. Clone repo

```bash
git clone https://github.com/thanhtt-than/vietnam-robusta-coffee-lakehouse.git
cd vietnam-robusta-coffee-lakehouse
```

### 2. Tạo file cấu hình `.env`

Tạo `.env` ở thư mục gốc (dùng cho Spark, Nessie và các script) và `infrastructure/airflow-v3/.env` (dùng cho Airflow). Các file này đã nằm trong `.gitignore`, **không commit**.

| Biến                                                                                            | Dùng cho                                           |
| ----------------------------------------------------------------------------------------------- | -------------------------------------------------- |
| `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `MINIO_BUCKET`, `MINIO_SECURE`        | Kết nối MinIO (bucket mặc định `coffee-lakehouse`) |
| `NESSIE_DB_PASSWORD`                                                                            | PostgreSQL của Nessie                              |
| `AIRFLOW_DB_PASSWORD`, `AIRFLOW_FERNET_KEY`, `AIRFLOW_API_SECRET_KEY`, `AIRFLOW_API_JWT_SECRET` | Airflow                                            |
| `AIRFLOW_ADMIN_USERNAME`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_ADMIN_EMAIL`                       | Tài khoản quản trị Airflow                         |

File `.env` của Airflow cũng cần `MINIO_ACCESS_KEY` và `MINIO_SECRET_KEY`.

### 3. Khởi động hạ tầng

```bash
# Mạng dùng chung cho các container
docker network create tlcn-lakehouse

# MinIO (alias "minio" trong mạng tlcn-lakehouse)
docker run -d --name tlcn-minio-test --network tlcn-lakehouse --network-alias minio \
  -p 9000:9000 -p 9001:9001 \
  -e MINIO_ROOT_USER=<MINIO_ACCESS_KEY> -e MINIO_ROOT_PASSWORD=<MINIO_SECRET_KEY> \
  -v "$(pwd)/infrastructure/minio/data:/data" \
  quay.io/minio/minio server /data --console-address ":9001"

# Spark + Nessie
docker compose --env-file .env -f infrastructure/lakehouse/docker-compose.yml up -d --build

# Airflow
docker compose -f infrastructure/airflow-v3/docker-compose.yml up -d --build
```

> `infrastructure/lakehouse/docker-compose.yml` đang gắn thư mục `D:/TLCN` vào `/workspace` của Spark. Nếu bạn clone repo ở chỗ khác, sửa dòng `- D:/TLCN:/workspace` thành đường dẫn của bạn.

| Dịch vụ       | Địa chỉ                |
| ------------- | ---------------------- |
| MinIO Console | http://localhost:9001  |
| Nessie API    | http://localhost:19120 |
| Airflow       | http://localhost:8081  |
| Dashboard     | http://localhost:8510  |

### 4. Cài thư viện cho dashboard

```bash
pip install -r dashboard/requirements.txt
```

## Cách sử dụng

### Chạy pipeline

Mở Airflow tại http://localhost:8081, bật DAG **`tlcn_full_lakehouse_pipeline`**. DAG tự chạy lúc 07:00 mỗi ngày; muốn chạy ngay thì bấm **Trigger**, hoặc:

```bash
docker exec tlcn-airflow-v3-scheduler airflow dags trigger tlcn_full_lakehouse_pipeline
```

Một lần chạy đầy đủ mất khoảng 1 giờ.

### Mở dashboard

```bash
python -m streamlit run dashboard/app.py --server.port 8510
```

Dashboard có 4 nhóm:

| Nhóm             | Trang                                                                 |
| ---------------- | --------------------------------------------------------------------- |
| Dự báo giá       | Dự báo giá cà phê Robusta · Khoảng giá và rủi ro · Lựa chọn đặc trưng |
| Giá nội địa      | Tổng quan · Xu hướng giá · Thời tiết · Phòng biểu đồ                  |
| London và tỷ giá | Truyền dẫn giá & tỷ giá · Nội địa & London                            |
| Cung và cầu      | So sánh thị trường · Cung & cầu · Xuất khẩu theo tháng                |

### Chạy riêng từng bước

Các script chạy trong container `tlcn-spark`, thư mục làm việc `/workspace`:

```bash
# Lấy lại giá BBW đến một ngày cụ thể
docker exec -w /workspace tlcn-spark python3 -m src.bronze.ingest_bbw_coffee --end-date 2026-12-12 --refresh-days 3

# Xuất data mart Gold ra Parquet cho dashboard
docker exec -w /workspace tlcn-spark /opt/spark/bin/spark-submit --master "local[2]" \
  --jars /workspace/infrastructure/iceberg/jars/iceberg-spark-runtime-3.5_2.12-1.10.1.jar,/workspace/infrastructure/iceberg/jars/iceberg-aws-bundle-1.10.1.jar \
  dashboard/export_marts.py

# So sánh 5 mô hình và phát hành dự báo
docker exec -w /workspace tlcn-spark python3 -m src.ml.compare_models \
  --input /workspace/dashboard/data/mart_robusta_forecast_input_daily \
  --output /workspace/output/ml/model_comparison
```

Cào lịch sử giá xăng dầu Petrolimex (chạy trên Windows):

```powershell
python -m src.bronze.crawl_petrolimex_fuel --since 2019-06-01
```

Kết quả ghi vào `output/fuel/petrolimex_fuel_prices.csv`.

## Kiểm thử

```bash
docker exec -w /workspace \
  -e PYTHONPATH=/workspace:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
  tlcn-spark python3 -m pytest -q -p no:cacheprovider tests
```

## Hạn chế

- Dự báo sau 7 phiên chưa tốt hơn cách giữ nguyên giá.
- Giá London lấy trong ngày có thể là giá giữa phiên nếu DAG chạy trước khi sàn đóng cửa.
- Dữ liệu chỉ phục vụ nghiên cứu, **không phải khuyến nghị mua bán**.
