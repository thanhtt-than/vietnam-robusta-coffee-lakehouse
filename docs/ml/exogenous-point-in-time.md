# Kiểm định point-in-time cho futures và USD/VND

Kiểm toán ngày 23/11/2026. Chỉ đọc catalog và object nguồn S3. DM15/DM16 Gold chưa có trong catalog đang chạy. Truy nguồn theo mã builder và kiểm tra dữ liệu thật trong Gold/Silver. Bronze `london_futures_raw` chưa đăng ký, nhưng đọc được metadata của đúng object mà Gold futures trỏ tới.

## Nguồn và thời điểm

| Nguồn | Ngày quan sát | Công bố hoặc lần đầu quan sát có bằng chứng | Mốc ingest có bằng chứng | Dòng có thể dùng cho PIT lịch sử |
|---|---|---|---|---:|
| London futures | `trade_date` từ cột `Ngày`, Gold lưu `trade_date_key` | Không có timestamp công bố theo phiên bản. `Lần cuối` là giá trong CSV. `gold_processed_at` và `silver_processed_at` là thời gian xử lý | Sidecar `ingested_at_utc` 13/10/2026 09:09:48, S3 HEAD cùng ngày. Đây là mốc duy nhất xác minh được hệ thống đã giữ đúng bản CSV | 0 trong 4.755 dòng cho các mốc đánh giá ML1 |
| USD/VND `usd_vnd_csv`, DAILY/CLOSE | `Date` trong CSV có giờ 23:58:00 ở cả 3.215 dòng. Silver chuyển sang date và bỏ giờ | Thiếu định nghĩa múi giờ và thời điểm công bố của giá close; 23:58 không đủ chứng minh đã công bố ở giờ đó | Sidecar `ingested_at_utc` 19/11/2026 06:58:35, S3 HEAD cùng ngày | 0 trong 3.215 dòng cho các mốc đánh giá ML1 |
| Spread staging | Ngày ghép BBW và London theo ngày thị trường | Snapshot chứng minh dữ liệu tồn tại khi được lưu, chưa chứng minh từng giá London có tại mốc dự báo BBW | Kế thừa bằng chứng của thành phần giá, không suy ngược từ ngày Iceberg commit | 0/1.775 dòng trial có spread |

Futures có 4.755 ngày duy nhất từ 14/01/2008 đến 04/09/2026. Thí nghiệm lấy 4.046 dòng `PASS`, loại 374 `OHLC_REVIEW` và 335 `VOLUME_REVIEW`. USD/VND có 3.215 ngày duy nhất từ 01/01/2015 đến 15/11/2026. Thời gian trong bảng là UTC đối với ingest. Mốc ingest chỉ chứng minh phiên bản tệp đã được lưu khi đó, không xác minh lại ngày công bố lịch sử.

## Truy nguồn theo nhóm cột

- **Futures trực tiếp.** `futures_price_usd_per_tonne` đi từ `fact_futures_price.last_price` qua giá trung bình theo ngày `futures_avg_last_price` của spread. `futures_avg_change_pct` lấy trung bình `change_percent`; ba cột `futures_observation_count`, `futures_valid_price_count`, `futures_ohlc_review_count` lần lượt đếm dòng, giá hợp lệ và cờ OHLC. Gold giữ `selected_bronze_object_key`, `selected_bronze_record_id` và vị trí bản ghi từ Silver. Silver đọc CSV lịch sử qua Bronze `london_futures_raw`, dùng ngày và thứ tự nguồn để chọn bản ghi. Các trường này mang cùng giới hạn thời gian của CSV.
- **FX trực tiếp.** `fx_rate_vnd_per_usd` là `fact_exchange_rate.rate_vnd`, từ Silver `exchange_rate_observations` và cột `Close` của CSV USD/VND. Gold giữ `object_key` và `bronze_record_id`. `fx_currency_pair`, `fx_source`, `fx_rate_type`, `fx_observation_date` là metadata quan sát; `fx_age_days` và `fx_quality_status` theo quy tắc ghép của DM15. `fx_close_change_pct` dùng chênh lệch với kỳ FX trước. Điều kiện Gold `fx_observation_date <= market_date` chưa loại được close công bố muộn trong cùng ngày.
- **Spread và cột dẫn xuất.** `change_gap_percentage_points` là chênh lệch phần trăm biến động nội địa và futures. DM15 tính `futures_price_vnd_per_kg` bằng giá USD/tấn nhân FX chia 1.000. `basis_domestic_minus_futures_vnd_kg`, `basis_pct_of_futures`, `fx_effect_on_futures_vnd_kg`, `futures_vnd_return_pct` và `domestic_futures_return_gap_pp` đều dẫn xuất từ các giá hoặc tỷ giá đã ghép. `rolling30_pair_observation_count` và các cột `rolling30_corr_*`, `rolling30_beta_*` dẫn xuất từ chuỗi lợi suất đã ghép. DM16 mang lại các cột này từ DM15. Chúng chỉ khả dụng khi toàn bộ thành phần cần thiết đã khả dụng; chưa có timestamp nguồn độc lập.

## Ghép và tập đánh giá

Bắt đầu từ 2.403 dòng BBW. Không có khóa tỉnh/ngày NULL hoặc trùng. Hai phép ghép bảo toàn bốn cột nhãn giá/ngày +1/+7 từng dòng. Giờ phát hành 20:00 Việt Nam là giả định. D+1 và D+2 giả định giá futures khả dụng lúc 06:00 Việt Nam, FX lúc 00:00 Việt Nam. Chỉ mang về bản mới nhất tại mốc phát hành, giới hạn tuổi theo ngày quan sát là 7 ngày lịch.

ICE công bố giờ giao dịch thông thường đến 17:30 London, tương đương 23:30 Việt Nam trong BST hoặc 00:30 ngày kế trong GMT. Đã kiểm thử hai mùa. Giờ phiên dùng làm mốc kiểm tra hướng thời gian, không xác minh giờ phát hành CSV. 1.775 dòng spread hiện có ghép futures cùng ngày, nên không dùng cùng ngày với mốc giả định 20:00. Với FX, có 1.935/2.403 dòng BBW trùng ngày quan sát FX; tất cả bị loại khỏi phép ghép cùng ngày. Đối chiếu quy ước cho hai nguồn sau as-of join có 0 vi phạm trong cả hai kịch bản. Không suy ra dữ liệu đã đạt PIT thật từ kết quả đó. [Giờ giao dịch Robusta của ICE](https://www.ice.com/products/37089079/Robusta-Coffee-Futures)

Cả D+1 và D+2 có cùng số dòng theo giai đoạn:

| Tập | Kỳ hạn | BBW đủ feature và nhãn | Futures đủ theo giả định | FX đủ theo giả định | Tập chung |
|---|---:|---:|---:|---:|---:|
| Validation | +1 | 599 | 599 | 599 | 599 |
| Validation | +7 | 575 | 575 | 575 | 575 |
| Test hồi cứu | +1 | 396 | 292 | 396 | 292 |
| Test hồi cứu | +7 | 396 | 292 | 396 | 292 |

Tất cả cấu hình chạy trên cùng tập chung ở mỗi fold. Nhãn huấn luyện giả định khả dụng từ 00:00 ngày sau ngày mục tiêu và phải có trước cutoff. Loại nhãn validation chưa khả dụng trước 01/07/2026. Số dòng theo tỉnh, horizon và tập nằm trong `coverage.csv`. Baseline cũng được chạy lại trên đúng tập chung.

## Kết quả độ nhạy và đánh giá tiếp theo

MAE/RMSE Test hồi cứu gộp bốn tỉnh, đơn vị đ/kg:

| Giả định | Kỳ | Naive | Ridge nội địa | Ridge + futures | Ridge + FX | Ridge + cả hai |
|---|---|---:|---:|---:|---:|---:|
| D+1 | +1 | 842 / 1.319 | 860 / 1.237 | 870 / 1.233 | 870 / 1.246 | 861 / 1.226 |
| D+1 | +7 | 1.561 / 1.901 | 1.456 / 1.789 | 1.411 / 1.731 | 1.543 / 1.885 | 1.639 / 2.006 |
| D+2 | +1 | 842 / 1.319 | 860 / 1.237 | 866 / 1.235 | 868 / 1.240 | 863 / 1.232 |
| D+2 | +7 | 1.561 / 1.901 | 1.456 / 1.789 | 1.432 / 1.757 | 1.529 / 1.867 | 1.699 / 2.089 |

Xếp theo MAE validation riêng cho từng tỉnh/kỳ và giả định, Naive được chọn ở đủ 16 nhóm. Futures có MAE Test thấp hơn tại +7 trong phân tích hồi cứu, song lựa chọn validation giữ Naive. Tập Test đã được xem trong các thử nghiệm trước. Đề xuất kỳ xác nhận mới bắt đầu sau ngày nghiệm thu nguồn thu futures/FX có timestamp theo phiên bản và đóng băng các mô hình. Dùng 60 kỳ quan sát BBW đủ điều kiện đầu tiên sau mốc đó cho mỗi tỉnh, sau khi đủ nhãn +7. Ngày bắt đầu cụ thể chờ nghiệm thu nguồn thu.

## Tái lập

Hai đầu vào JSON được trích chỉ đọc. Futures chọn `fact_futures_price` với `source_key=1013198516018842028` và `last_price>0`, đổi `trade_date_key` từ yyyyMMdd sang date. FX chọn `fact_exchange_rate` theo `currency_pair='USD/VND'`, `frequency='DAILY'`, `rate_type='CLOSE'`, `source='usd_vnd_csv'` và `rate_vnd>0`. Giữ khóa object để đối chiếu S3.

Từ checkout ML, chạy lệnh sau. Output mới nằm trong `output/ml/exogenous/sensitivity` và không ghi đè holdout hay SQLite.

```powershell
python -m src.ml.baselines.ml1_exogenous_sensitivity --prices src/ml/datasets/price_dataset_v1.csv --futures output/ml/exogenous/futures.json --fx output/ml/exogenous/fx.json --output output/ml/exogenous/sensitivity
```
