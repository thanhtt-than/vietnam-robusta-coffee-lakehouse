# Kiểm toán dữ liệu dự báo Robusta

Ngày 22/11/2026. Spark đọc các bảng hiện hành qua Nessie và Iceberg. Các truy vấn kiểm toán không ghi bảng. Số mẫu sau lag và nhãn được đối chiếu với bản xuất thử `src/ml/datasets/price_dataset_v1.csv`.

**Gate 1 chưa đạt.** Dữ liệu có độ phủ cho cả bốn bài toán. Cần xác minh thời điểm công bố và lịch sử sửa đổi của giá nội địa và xuất khẩu toàn quốc trước khi chốt bộ đặc trưng, mốc chia dữ liệu và backtest chính.

## ML1, ML2 và ML4

Chọn thử chuỗi BBW vì có độ phủ chung cho bốn tỉnh từ 15/11/2024 đến 14/10/2026. Mỗi tỉnh có 603 bản ghi nguồn. Loại chín bản ghi xung đột trên cả bốn tỉnh. Trong phần còn lại, không có khóa tỉnh/ngày trùng. Khoảng cách lớn nhất giữa hai quan sát liên tiếp là bốn ngày lịch ở mỗi tỉnh.

| Tỉnh | Giá BBW PASS | Có lag 7 và nhãn +1 | Có lag 7 và nhãn +7 | Giảm ít nhất 5% trong số nhãn +7 |
|---|---:|---:|---:|---:|
| Đắk Lắk | 601 | 593 | 587 | 67 / 594 |
| Đắk Nông | 600 | 592 | 586 | 66 / 593 |
| Gia Lai | 601 | 593 | 587 | 67 / 594 |
| Lâm Đồng | 601 | 593 | 587 | 73 / 594 |

Đếm +1/+7 theo số quan sát BBW đạt chất lượng của từng tỉnh. Mức giảm ít nhất 5% xuất hiện ở khoảng 11–12% nhãn +7 trên toàn bộ bản xuất, trước khi chia theo thời gian. Độ biến động ML4 dự kiến tính trên bảy log-return sau kỳ gốc. Nhãn ML4 cần kiểm tra riêng khi xây dựng bảng nhãn.

## ML3

`fact_coffee_trade_monthly` có 1.312 dòng. `ALL_MARKETS` có 141 tháng liên tục từ 01/2015 đến 09/2026. Hai chỉ tiêu lượng (tấn) và kim ngạch (nghìn USD) đều có đủ ở 141 tháng. Phạm vi là cà phê xuất khẩu toàn quốc theo nguồn Hải quan. Dự báo +1/+3 sử dụng tháng mục tiêu theo lịch và cần biết tháng số liệu mới nhất đã công bố tại mỗi kỳ dự báo.

## Tính khả dụng theo thời điểm

| Nguồn | Bằng chứng kiểm toán và điều kiện sử dụng |
|---|---|
| Giá nội địa | Gold/Silver có ngày báo giá và thông tin bản ghi nguồn. Cần đối chiếu thời điểm công bố BBW hoặc xác minh quy tắc trễ thận trọng cùng lịch sử sửa đổi. Thời điểm chạy ETL chỉ ghi nhận xử lý dữ liệu. |
| Xuất khẩu | Gold có năm/tháng và truy vết CSV. Cần lịch phát hành theo tháng và phiên bản số liệu đã có tại từng kỳ dự báo. |
| London futures | Có 4.755 quan sát với ngày giao dịch. Cần xác minh thời điểm giá đóng cửa khả dụng theo múi giờ và quy tắc xử lý phiên thay đổi. |
| USD/VND | Chuỗi CSV DAILY/CLOSE có 3.215 quan sát. Excel DAILY/PUBLISHED và IMF MONTHLY có lịch khác. Cần chọn một chuỗi, kiểm tra lịch công bố và phiên bản. |
| Thời tiết | Gold có 97.620 dòng. Cần phân biệt dữ liệu quan sát hoàn tất với bản tin dự báo có dấu thời gian phát hành. |
| Tin tức | Mart tổng hợp theo ngày đăng. Cần xác minh thời điểm đăng và chính sách độ trễ khi chỉ có ngày. |
| Nhiên liệu | Mart dùng ngày hiệu lực. Cần đối chiếu với thời điểm thông báo khả dụng. |
| PSD và tồn kho | Cần kiểm tra ngày phát hành, kỳ số liệu và lịch sử điều chỉnh của từng chuỗi. |

Điều kiện nghiệm thu là `available_at <= forecast_origin` trên từng bản ghi được dùng cho đặc trưng. Điều kiện tương tự áp dụng với thời điểm khả dụng của nhãn khi đưa mẫu vào tập huấn luyện. Các nguồn ngoại sinh thiếu bằng chứng công bố chỉ phù hợp cho thí nghiệm độ nhạy có ghi rõ giả định.

## Tái kiểm tra

### Đối chiếu thời điểm công bố

- **BBW.** Trong 31 tệp JSON lịch sử tại `raw_data/coffee_2026-09-05/`, có 2.395 dòng thuộc bốn tỉnh và 2.246 cặp tỉnh/ngày. Chín cặp có nhiều mức giá trong tập tệp. 2.315 dòng có ngày ghi trong `updated_at` muộn hơn `quote_date_vn`. Ví dụ Đắk Lắk ngày 05/09/2026 có `quoted_at = 23:59:59+07:00` và `updated_at = 22:15:04+07:00`. Các trường này chưa xác định được thời điểm bản giá đầu tiên có trên API. Có thể dùng thời điểm lần đầu hệ thống lưu được từng phiên bản để đánh giá từ lúc bắt đầu lưu lịch sử.
- **Hải quan.** [Danh mục số liệu định kỳ](https://kv13.customs.gov.vn/modules/tkhq_solieu_danhsach/index.jsp) có trường thời gian công bố và trạng thái. [Bảng 14B sơ bộ tháng 05/2026](https://files.customs.gov.vn/CustomsCMS/TONG_CUC/2026/6/4/2026-t5-2x%28ta-sb%29.pdf) nằm ở đường dẫn ngày 04/06/2026 và ghi 143.009 tấn, 639.393.552 USD. CSV năm 2026 của dự án ghi 143.388 tấn, 640.636 nghìn USD cho cùng tháng. Hai bộ số khác nhau. Cần đối chiếu ngày công bố trong danh mục và xác định phiên bản của CSV trước khi dùng cho backtest. Ngày trong đường dẫn PDF là manh mối, chưa đủ để xác nhận ngày phát hành đầu tiên.

Chạy `run_spark.ps1 -Script src/ml/audit/discover_gold.py` khi thư mục mã này được mount làm `/workspace` trong container Spark. Nếu đang dùng container mount từ checkout khác, cần đưa script kiểm toán vào container trước khi chạy. Mốc thời gian chia train, validation và test cần chốt sau khi có bằng chứng khả dụng.

### Theo dõi các phiên bản mới

Job `python -m src.bronze.ingest_bbw_coffee` ghi `response_seen_at_utc` vào metadata của mỗi trang BBW được lưu. Khi thu định kỳ, hãy giới hạn ngày bắt đầu vào khoảng cần theo dõi và đặt `--refresh-days` phù hợp với khoảng cần kiểm tra sửa giá.

Chạy `python -m src.ml.audit.export_bbw_versions --output output/ml/bbw_quote_versions.csv` từ thư mục dự án đã cấu hình MinIO. Lệnh đọc các snapshot đã lưu, đối chiếu SHA-256 của payload, rồi xuất thời điểm sớm nhất của từng phiên bản. Snapshot cũ dùng `ingested_at_utc` nếu metadata có trường này. Thời điểm lần đầu hệ thống ghi nhận có thể muộn hơn thời điểm BBW công bố.

Tệp [customs-release-evidence.csv](customs-release-evidence.csv) lưu kết quả đối chiếu theo tháng và phiên bản. Cột `verified_publication_date` để trống khi mới có ngày trong đường dẫn PDF. Dòng có `match_status=MISMATCH` chưa dùng để gán thời điểm khả dụng cho bản CSV dự án.

Lần xuất kiểm toán ngày 22/11/2026 đọc được 2.572 phiên bản BBW. Các mốc lần đầu của tập đã lưu đều lấy từ `ingested_at_utc`, nằm trong khoảng 18:53–19:08 UTC ngày 13/10/2026 (01:53–02:08 giờ Việt Nam ngày 14/10). Tập này chỉ chứng minh thời điểm hệ thống lưu được các phiên bản, nên không dùng mốc đó để suy ngược ngày công bố lịch sử.

Sau khi sửa truy vấn BBW để API tự suy ra `date_range` từ `from` và `to`, job lưu thành công 10 bản ghi cho ngày 21–22/11/2026. Lần xuất kiểm toán tiếp theo đọc được 2.580 phiên bản, gồm tám bản ghi mới của bốn tỉnh với `first_seen_at_utc` là 10:10:49 UTC ngày 22/11/2026 (17:10:49 giờ Việt Nam).

### Thí nghiệm độ nhạy ML1

Chạy từ thư mục dự án:

```powershell
python -m src.ml.baselines.price_sensitivity --dataset src/ml/datasets/price_dataset_v1.csv --output output/ml/price_sensitivity
```

Thử ba giả định giá BBW khả dụng sau 0, 1 hoặc 2 ngày lịch. Kỳ +1/+7 là kỳ báo giá khả dụng tiếp theo theo thứ tự quan sát của từng tỉnh. Mỗi tháng huấn luyện Ridge bằng tập mở rộng chỉ gồm các nhãn giả định đã khả dụng trước đầu tháng. Mô hình Naive dùng giá mới nhất ở kỳ gốc. Hai mô hình dùng cùng tập đánh giá và chỉ dùng lịch sử giá.

Trong cả ba giả định, Naive có MAE validation thấp hơn Ridge cho cả hai kỳ hạn: khoảng 762 VND/kg ở +1 và 2.126 VND/kg ở +7. Kết quả dùng để kiểm tra pipeline và độ nhạy với giả định độ trễ đồng nhất. Bản giá lịch sử có thể đã bị chỉnh sửa, vì vậy đây vẫn là thí nghiệm trên snapshot và Gate 1 vẫn mở. Kết quả theo tỉnh/tháng nằm trong `metrics_by_fold.csv`, kèm ngày dự báo, mốc huấn luyện và SHA-256 dữ liệu trong `predictions.csv`.

### Theo dõi dự báo BBW từ thời điểm phát hành

Chạy `./run_bbw_forward.ps1` trong môi trường đã cấu hình MinIO. Lệnh thu lại ba ngày gần nhất, xuất phiên bản đã xác minh và cập nhật sổ SQLite `output/ml/bbw_forward_price.sqlite`. Baseline lấy mức giá mới nhất hệ thống đã ghi nhận trong ngày Việt Nam. Mỗi tỉnh/ngày có tối đa một bản dự báo cho từng kỳ +1 và +7. Sổ lưu thời điểm phát hành thực tế, phiên bản đầu vào và giá dùng để dự báo.

Kỳ +1 và +7 được đếm theo các ngày báo giá tiếp theo mà hệ thống thu được sau lúc phát hành. Nếu bỏ lỡ một ngày thu và API không trả lại giá ngày đó, kỳ đánh giá có thể khác lịch báo giá đầy đủ. Khi đủ kỳ, sổ ghi giá của phiên bản đầu tiên thu được cho ngày mục tiêu và giữ kết quả đã chấm để các lần chạy lại có cùng kết quả.

Lần khởi tạo 22/11/2026 ghi tám dự báo cho bốn tỉnh. Tám bản đang đợi kỳ mục tiêu. Kiểm thử với snapshot giả lập đã xác nhận việc chạy lại không tạo bản trùng, và +1/+7 chỉ được chấm sau khi đủ ngày quan sát.

Trên máy giới hạn chạy tệp PowerShell, dùng `python -m src.ml.baselines.run_forward_price`. Thêm `--env-file` nếu cấu hình MinIO đang nằm ở checkout khác. Dashboard có trang **Theo dõi dự báo BBW** để xem số đã phát hành, số đã chấm, số đang chờ và MAE theo tỉnh/kỳ hạn. Ô MAE để trống khi chưa chấm được dự báo nào.
