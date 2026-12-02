# Nghiệm thu triển khai ML Lakehouse

Ngày 22/11/2026, nhánh `feature/ml-decision-support`, nền `7b52999d4cbdab6c627f0a084cd9ec5c6c3e522b`. Thay đổi giữ tại checkout ML trong OneDrive. Container Spark gắn checkout `vietnam-robusta-coffee-lakehouse-git` ở `/workspace`. Bản đề xuất tìm thấy trong Downloads là `De_xuat_ML_Decision_Support_Robusta_Lakehouse.docx`, không có hậu tố `(1)`.

## Ma trận nghiệm thu

| Gate | ML1 giá | ML2 hướng và rủi ro | ML3 xuất khẩu | ML4 biến động | Tích hợp |
|---|---|---|---|---|---|
| 1 Kiểm toán nguồn | PARTIAL · bốn tỉnh có kiểm toán, lịch phiên bản lịch sử còn thiếu | PARTIAL · cùng nguồn BBW | PARTIAL · đã liệt kê chính xác 10 mốc +1 và 14 mốc +3 còn thiếu | PARTIAL · cùng nguồn BBW | PARTIAL · consumer kiểm tra staging và quay lui Parquet đều khớp 8.124 dòng; Gold gốc vẫn thiếu metadata |
| 2 Feature và target | PARTIAL · staging 2.403 dòng đối chiếu đúng nhãn +1/+7 v1 | PARTIAL · có nhãn +7 | PARTIAL · có chuỗi ALL_MARKETS | PARTIAL · có nhãn 7 log-return | BLOCKED · bốn bảng feature/target chính thức chờ Gate 1; trial chỉ dùng nghiên cứu |
| 3 Baseline walk-forward | PASS · [kết quả ML1](data-audit.md#thí-nghiệm-độ-nhạy-ml1) | PASS · [tần suất lịch sử](additional-sensitivity.md) | PASS · [Seasonal Naive trên snapshot](additional-sensitivity.md) | PASS · [biến động lịch sử](additional-sensitivity.md) | PARTIAL · 5 mục registry pilot/nghiên cứu đã ghi vào Iceberg, chưa đồng bộ metrics và dự báo |
| 4 Đánh giá ứng viên | PARTIAL · Ridge và LightGBM, chung/theo tỉnh, khoảng dự báo validation | PARTIAL · Logistic, PR-AUC, Brier, calibration và ngưỡng thử nghiệm | PARTIAL · Ridge, MAE/WAPE/bias; chưa có test theo ngày công bố | PARTIAL · Ridge, MAE/RMSE; chưa kiểm chứng regime và cảnh báo | BLOCKED · chưa có test mới đủ điều kiện và ablation ngoại sinh có bằng chứng |
| 5 Inference | PARTIAL · +1 chấm 4/4, MAE 0 đ/kg; +7 chờ 4/4 | BLOCKED · thiếu nghiệm thu | PARTIAL · backtest point-in-time trên tập con 22/32 và 16/30 mốc, chưa vận hành chính thức | BLOCKED · thiếu nghiệm thu | PARTIAL · sổ SQLite kiểm tra retry, chưa ghi bảng production |
| 6 Sản phẩm | PARTIAL · trang theo dõi giá đã chạy | PARTIAL · trang rủi ro hiển thị kết quả nghiên cứu | PARTIAL · trang xuất khẩu và độ phủ có bằng chứng | PARTIAL · trang biến động hiển thị kết quả nghiên cứu | PARTIAL · ba lệnh tác vụ và lần thử lại sau lỗi đã chạy; chưa có Airflow scheduler |

Gate 3 PASS chỉ xác nhận baseline nghiên cứu chạy hết các fold và đã có kết quả lưu. [Registry](model-registry.json) ghi riêng pilot live, mô hình được chọn trên validation và trạng thái nghiên cứu. Chưa có suy luận chính thức của ML2–ML4.

## Dashboard và dữ liệu

`observation_date` là ngày báo giá hoặc kỳ dữ liệu. `available_at` là lúc hệ thống BBW đã nhận phiên bản, hoặc 00:00 ngày sau ngày đăng đối với bản NSO chỉ có ngày. `forecast_origin` là mốc dùng để phát hành dự báo. Chỉ dùng phiên bản có `available_at <= forecast_origin`. Với fold huấn luyện, nhãn phải khả dụng trước cutoff. Phần dữ liệu giá ngoại sinh và lịch điều chỉnh lịch sử chưa đạt điều kiện ablation. [Kiểm toán nguồn và quy tắc chi tiết](data-audit.md)

Grain SQLite là tỉnh, ngày giá đầu vào, kỳ hạn quan sát. Đơn vị giá và sai số là VND/kg. Grain dữ liệu tháng là tháng, `ALL_MARKETS`, phiên bản công bố. Đơn vị xuất khẩu là tấn và nghìn USD. Nhãn ML2 dùng xác suất 0–1. Volatility ML4 là độ lệch chuẩn mẫu của bảy log-return, được đánh giá tách khỏi khoảng dự báo ML1.

| Tập dữ liệu | Khóa dự kiến | Trường chính |
|---|---|---|
| `price_features_daily` | dataset_version, tỉnh, forecast_origin | Giá đầu vào, lag quan sát, thống kê giá quá khứ, phiên bản và thời điểm khả dụng |
| `price_targets_daily` | dataset_version, tỉnh, forecast_origin, kỳ hạn, target_name | Ngày mục tiêu, giá/nhãn/biến động mục tiêu, thời điểm nhãn khả dụng |
| `export_features_monthly` | dataset_version, forecast_origin_month | Tháng nguồn đã biết, lag, giá trị cộng dồn theo cửa sổ quá khứ và bằng chứng phiên bản |
| `export_targets_monthly` | dataset_version, forecast_origin_month, kỳ hạn, target_name | Tháng mục tiêu, tấn hoặc nghìn USD, phiên bản dùng để chấm |

Các bảng feature chỉ nhận cột cho phép và không chứa nhãn, giá thực tế hay cờ đủ điều kiện tính từ nhãn tương lai. Các khóa được kiểm tra trước khi ghi. Việc chốt schema triển khai của bốn bảng vẫn chờ Gate 1.

## Lệnh và bằng chứng tái lập

```powershell
python -m src.ml.baselines.run_forward_price --env-file ../vietnam-robusta-coffee-lakehouse-git/.env
python -m src.ml.audit.check_export_availability --catalog docs/ml/customs-release-evidence.csv --predictions output/ml/additional_sensitivity/predictions.csv
python -m src.ml.audit.summarize_experiments --predictions output/ml/additional_sensitivity/predictions.csv
python -m src.ml.baselines.price_interval_validation --dataset src/ml/datasets/price_dataset_v1.csv --output output/ml/price_interval_validation
```

- BBW thu 15 dòng ngày 20–22/11. ML1 chấm +1 0/4 và +7 0/4. Không phát hành trùng.
- ML1 validation mới chỉ dùng nhãn giả định khả dụng trước 01/07/2026. Mỗi fold dành 60 ngày trước cutoff để hiệu chuẩn khoảng 90%. MAE Naive là 759,77 VND/kg (+1) và 2.077,04 VND/kg (+7). Độ phủ tương ứng 94,5% và 92,2%, độ rộng trung bình 5.084 và 13.481 VND/kg. Ridge và LightGBM có MAE cao hơn Naive ở cả hai cách huấn luyện trên lần chạy này. LightGBM được cài vào thư mục tạm cho thí nghiệm.
- Diagnostics ML2–ML4 đọc dự báo đã lưu và bổ sung chỉ số. Ngưỡng ML2 tối đa hóa F1 trên validation đã purge, dùng ngưỡng cao hơn khi hòa. Kết quả trên holdout đã xem được ghi là phân tích hồi cứu. Không chạy lại huấn luyện hoặc ghi đè holdout.
- DAG `robusta_ml_research_audit` chạy thủ công, có retry và xuất artifact kiểm toán. Môi trường hiện có không tìm thấy Airflow runtime. Chưa kết nối DAG build features, inference chính thức và Iceberg write.
- Script `src/ml/init_catalog.py --apply` đã tạo và xác minh schema của `model_registry`, `model_experiments`, `model_metrics`, `predictions`, `market_scenarios` và `ml_pipeline_runs` trong `lakehouse.ml`. Spark ghi 5 mục từ manifest qua cờ `--registry` bằng `MERGE` theo `model_id`. Lần chạy lại xác nhận vẫn đủ 5 mục, không trùng. Metrics và dự báo vẫn nằm trong artifact cục bộ. Năm bảng còn lại mới có schema.
- AppTest kiểm tra các trang Nội địa & London, Theo dõi dự báo BBW, Risk & Volatility, Export Forecast và Decision Support. Endpoint sức khỏe của Streamlit đang chạy trả `ok`.
- [Chẩn đoán và phương án DM16](dm16-recovery.md) ghi snapshot, bucket, object metadata bị thiếu và kiểm tra S3. Chờ duyệt trước khi khôi phục object, thay catalog hoặc tạo lại bảng.
- Consumer export đã chạy trên ref Nessie ghim theo hash với snapshot spread `945896601925421569`. Lượt thử Iceberg và lượt quay lui Parquet đều đọc 8.124 dòng, 13 cột, khớp giá trị hai chiều. Truy vấn sau thử nghiệm xác nhận con trỏ Gold giữ nguyên.
- WSL chỉ có `docker-desktop`; Ubuntu trả `WSL_E_DISTRO_NOT_FOUND`. Docker không có image Airflow, Windows không có CLI Airflow. Đã sửa ký tự `+` thừa trong hai lệnh của DAG. Ba lệnh Bash chạy thành công, thử chèn exit 43 xác nhận file tạm được dọn và artifact đang công bố vẫn giữ nguyên. Lần chạy lại xuất báo cáo hợp lệ. Đây là kiểm thử lệnh tác vụ, chưa xác nhận retry của scheduler.

## Nội dung trình bày

1. Kiến trúc Bronze, Silver, Gold và lớp ML. Nêu rõ checkout ML và Docker mount Spark.
2. Demo trang BBW. Mở sổ dự báo, so sánh trạng thái đang chờ với kết quả nghiên cứu.
3. So sánh baseline và ứng viên trên cùng kỳ. Nêu độ phủ khoảng dự báo ML1 và kết quả giữ lại ML2–ML4.
4. Minh họa point-in-time ML3 bằng bản XLS và giới hạn số mốc Seasonal Naive chạy được.
5. Kết luận nghiệm thu theo Gate 1–6 và dữ liệu cần bổ sung để triển khai chính thức.
