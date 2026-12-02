# Chẩn đoán và phương án khôi phục DM16

## Bằng chứng chỉ đọc

| Trường | Giá trị |
|---|---|
| Catalog | Nessie nhánh `main`, bảng `lakehouse.gold.mart_futures_domestic_spread` |
| Snapshot ID catalog | `6247601824855437877` |
| Bucket | `coffee-lakehouse` |
| Object key | `iceberg-warehouse/gold/mart_futures_domestic_spread_a956570f-0770-42df-9115-ef19d7a3baec/metadata/00000-4da4ff10-b1f8-48d6-b2e1-930f0b4f4a93.metadata.json` |
| Loại object | JSON metadata cấp bảng Iceberg |
| Spark | Đọc `snapshots`, `history`, `manifests`, `files` và `COUNT(*)` đều gặp S3 404 |
| S3 | HEAD và GET trả `NoSuchKey`. LIST theo tiền tố DM16 không thấy object |
| Đối chứng cấu hình | Warehouse REST là `s3://coffee-lakehouse/iceberg-warehouse`. MinIO chạy tại cổng 9000. HEAD thành công trên một file Parquet của `model_registry` trong cùng bucket và warehouse |

Spark chưa đến bước đọc manifest hoặc file dữ liệu. Bằng chứng xác định object đầu tiên bị thiếu là metadata JSON mà Nessie tham chiếu. Các lần kiểm tra bản sao cục bộ và lịch sử Git chưa tìm được chuỗi object snapshot gốc. Lỗi mapping cấu hình chưa được quan sát. Không sửa cấu hình, catalog hay object.

Tra riêng tại cùng ref `main@ff06443d394c752d3add31ba3fe5de37be326e82b3960aed2f63b6f23011172a`: `gold.mart_robusta_ml_features_daily` trả `CONTENT_NOT_FOUND`, không có metadata location hay snapshot ở hash đó. `gold.mart_futures_domestic_spread` sở hữu đúng location và snapshot nêu trên.

## Nguồn đối chiếu và phương án

Bản Parquet ở checkout `vietnam-robusta-coffee-lakehouse-main/dashboard/data/mart_futures_domestic_spread` đọc được **8.124 dòng**, 13 cột, từ 02/01/2020 đến 04/09/2026. Khóa `market_date, province, price_series_key` không null và không trùng. SHA-256 của file là `ec87573ed4725a7d5e19046a15d69761b3062d121788ab14e90294ca163e5418`. Bản này cung cấp giá trị đối chiếu, chưa xác nhận có thể khôi phục ID snapshot cũ.

Script `dashboard/export_marts.py` ánh xạ tên thư mục đó trực tiếp từ `lakehouse.gold.mart_futures_domestic_spread`. Thư mục có `_SUCCESS`, Spark builder của bảng spread dùng đúng grain, và 13 cột chứa giá nội địa, giá London cùng các chỉ số chênh lệch. Không tìm thấy bản lưu stdout `EXPORT_PASSED` trong các log đã tra, nên chưa xác nhận được snapshot nào đã sinh bản export này.

1. Nếu tìm được backup Iceberg đầy đủ, kiểm tra đúng metadata, danh sách manifest, manifest và các data file mà snapshot trỏ tới. Khôi phục đúng key qua S3 API sau khi được duyệt, rồi đọc lại snapshot và so sánh với Parquet.
2. Nếu chỉ có Parquet, đề xuất tạo bảng Iceberg khôi phục **tên riêng** từ bản Parquet 8.124 dòng sau khi được duyệt. So schema, khóa, miền ngày, số dòng và nội dung hai chiều. Sau khi nghiệm thu bảng staging mới quyết định cách chuyển người dùng hoặc catalog sang bảng mới. Phương án này tạo snapshot mới.

Ngày 23/11 đã tạo `lakehouse.ml.mart_futures_domestic_spread_recovery_staging`, snapshot `945896601925421569`. Spark đọc 8.124 dòng, dtypes trùng hoàn toàn; `EXCEPT ALL` hai chiều không có dòng khác biệt. Spark hoàn thành xác minh; bước dọn file tạm ban đầu thiếu quyền và đã được thực hiện riêng. Nessie tại hash mới `8b187fb2fb12a464f6abbaa065b3e684a4c862b93eed568e9af915d0c84be964` vẫn trỏ bảng Gold gốc đến snapshot và metadata location cũ. Chưa đổi con trỏ, đổi tên hoặc chuyển Dashboard sang staging.

## Thử nghiệm xây feature từ spread staging

Không tìm thấy job build `mart_robusta_ml_features_daily` hoặc log dry run mang tên đó trong workspace và lịch sử Git đã kiểm tra. Ổ `D:/TLCN` không có đường dẫn dự án. Builder spread hiện có đọc hai fact giá và ba dimension, rồi tạo bảng 13 cột không có nhãn. Bằng chứng so sánh nhãn còn giữ được là `price_dataset_v1.csv` và `price_dataset_v1.log`.

Job thử `src/ml/audit/build_dm16_trial.py` chạy trong Spark từ thư mục tạm, lấy chuỗi giá BBW theo ngày từ bản v1 và chỉ đọc spread từ `lakehouse.ml.mart_futures_domestic_spread_recovery_staging`. Tính lag và nhãn trước khi ghép spread để các ngày không có phiên London vẫn được đếm theo lịch quan sát BBW. Bảng đích riêng `lakehouse.ml.mart_robusta_ml_features_daily_trial` có snapshot **`3914016861428023062`**. Spark đọc lại và đối chiếu toàn bộ nội dung hai chiều trong lượt viết.

| Tỉnh | Chuỗi giá | Dòng | Có spread | Nhãn +1 | Nhãn +7 |
|---|---:|---:|---:|---:|---:|
| Đắk Lắk | 1054952419196863683 | 601 | 444 | 600 | 594 |
| Đắk Nông | 782670254444294894 | 600 | 443 | 599 | 593 |
| Gia Lai | 1140143833368183743 | 601 | 444 | 600 | 594 |
| Lâm Đồng | 816700912969403385 | 601 | 444 | 600 | 594 |

Grain là tỉnh, ngày quan sát và chuỗi giá. Có **2.403 dòng**, **0 khóa NULL**, **0 dòng trùng**, từ 15/11/2024 đến 14/10/2026. Toàn bộ 12 cột chung của dry run giá v1 khớp, trong đó độ lệch chuẩn được so với dung sai `1e-8`. 628 dòng không ghép được giá London. Bảng thử thêm khóa chuỗi, sáu cột spread và cờ chất lượng, tổng **20 cột**. Sáu cột spread dùng cho nghiên cứu lịch sử vì chưa xác minh `available_at`.

Schema đầy đủ theo thứ tự ghi:

```text
province_code string, observation_date date, price_series_key bigint,
province string, price_vnd_kg double, lag_1 double, lag_7 double,
rolling_mean_7 double, rolling_std_7 double, target_h1 double, target_h7 double,
target_date_h1 date, target_date_h7 date,
futures_avg_last_price decimal(19,2), futures_avg_change_pct decimal(13,3),
futures_observation_count bigint, futures_valid_price_count bigint,
futures_ohlc_review_count bigint, change_gap_percentage_points decimal(29,3),
data_quality_status string
```

### Phương án chuyển và quay lui

1. Sau khi duyệt, thử chuyển cấu hình của một consumer trên ref kiểm thử sang snapshot spread staging đã kiểm chứng. Đối chiếu schema, grain, 8.124 dòng và các truy vấn Dashboard. Chỉ dùng bảng feature trial cho công việc nghiên cứu.
2. Nếu bắt buộc giữ tên Gold, thử thao tác chuyển con trỏ trên một nhánh Nessie riêng. Ghi lại ref/hash hiện dùng và snapshot staging. Chỉ đưa thay đổi vào ref phục vụ sau khi kiểm thử truy cập, đối chiếu kết quả và được duyệt.
3. Nếu chuyển đổi lỗi, đưa consumer về Parquet xác minh hoặc về cấu hình đọc staging đã kiểm chứng. Giữ ref trước chuyển cho truy vết. Con trỏ Gold gốc vẫn thiếu metadata, nên quay về ref đó chỉ khôi phục cấu hình cũ, không khôi phục khả năng đọc Iceberg.

### Kiểm thử consumer và quay lui

Consumer được chọn là `dashboard/export_marts.py`, vốn đọc `lakehouse.gold.mart_futures_domestic_spread`. Lượt thử dùng chung hàm export của consumer, ghi vào thư mục tạm trong Spark. Ref kiểm thử chỉ đọc là `main@bca93c09f592cd19c0ac3324dc67e8b4c2b52741ca2b7db8250f42351119d9eb`. Spark đọc riêng snapshot `945896601925421569` của bảng spread staging. Bảng feature trial snapshot `3914016861428023062` vẫn là thử nghiệm **2.403 dòng BBW**, có spread ở **1.775 dòng**, và không được dùng làm bảng thay thế cho nguồn spread.

| Chế độ | Dòng | Cột | Khóa NULL hoặc trùng | Chênh lệch hai chiều với export từ Parquet |
|---|---:|---:|---:|---:|
| Snapshot spread staging | 8.124 | 13 | 0 | 0 |
| Sau khi quay lui về Parquet | 8.124 | 13 | 0 | 0 |

Cả hai lượt khớp toàn bộ schema Spark sau khi đọc lại output, gồm kiểu dữ liệu và thứ tự cột. Phép `EXCEPT ALL` hai chiều xác nhận khớp giá trị. Lượt quay lui ghi vào cùng đích thử nghiệm sau khi đổi nguồn về Parquet. Catalog phục vụ và thư mục Dashboard đang sử dụng giữ nguyên. Sau kiểm thử, truy vấn Nessie cho bảng Gold vẫn trả snapshot `6247601824855437877` và location lỗi cũ.

Lệnh chạy trong container sau khi sao chép script, module export và file Parquet đối chiếu vào thư mục thử nghiệm:

```bash
/opt/spark/bin/spark-submit --master 'local[2]' \
  --jars /workspace/infrastructure/iceberg/jars/iceberg-spark-runtime-3.5_2.12-1.10.1.jar,/workspace/infrastructure/iceberg/jars/iceberg-aws-bundle-1.10.1.jar \
  --py-files /tmp/robusta-consumer-T2vdzX/export_marts.py \
  /tmp/robusta-consumer-T2vdzX/check.py \
  --catalog-ref main@bca93c09f592cd19c0ac3324dc67e8b4c2b52741ca2b7db8250f42351119d9eb \
  --reference /tmp/robusta-consumer-T2vdzX/reference.parquet \
  --output /tmp/robusta-consumer-T2vdzX/output
```

`D:/TLCN` tiếp tục không tồn tại trên máy trong phiên kiểm tra. Chưa có bằng chứng bổ sung về job có nhãn với 8.124 dòng, nên giữ hai bằng chứng riêng: spread 8.124 dòng để nghiệm thu consumer và feature trial 2.403 dòng để đối chiếu nhãn v1.
