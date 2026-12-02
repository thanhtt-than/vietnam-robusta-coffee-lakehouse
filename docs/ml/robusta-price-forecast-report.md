# Thực nghiệm dự báo giá cà phê Robusta nội địa

**Run 20261203T004153-18b78911** · **Mốc báo cáo 25/11/2026 giờ Việt Nam** · Chạy 03/12/2026 lúc 00:41:53 UTC+07.

## Bài toán và dữ liệu

Dự báo giá BBW theo tỉnh, đơn vị đồng/kg, tại quan sát thứ nhất hoặc thứ bảy của **cùng chuỗi** sau ngày quan sát đầu vào. 31 JSON trong `raw_data/coffee_2026-09-05` khớp SHA-256 và metadata của manifest nghiệm thu. Bộ lọc lấy sản phẩm COFFEE, chuỗi `COFFEE/<tỉnh>`, đồng tiền VND, đơn vị VND/KG và giá dương. Độ hạt thực nghiệm là **mã chuỗi × ngày quan sát**. Mỗi tỉnh có đúng một chuỗi trong tập. `quote_date_vn` là ngày báo giá, `price` là giá gốc. Ngày xác minh được chạy từ 15/11/2024 đến 05/09/2026.

Có 3.025 dòng nguồn, trong đó 630 dòng ngoài bộ lọc, 2.395 dòng hợp lệ trước khử trùng, 140 bản lặp đồng nhất và 18 dòng thuộc chín khóa giá mâu thuẫn. Nhóm loại toàn bộ các khóa mâu thuẫn vì thiếu thứ tự phiên bản đáng tin cậy. Chuỗi sạch có 2.237 dòng, gồm Đắk Lắk 562, Đắk Nông 558, Gia Lai 559 và Lâm Đồng 558. Ngày của các dòng hợp lệ đều phân tích được. Bộ dựng đối chiếu từng ngày nhãn với lịch quan sát đã sắp xếp của tỉnh. FX và London nằm ngoài phép so sánh chính vì kiểm toán trước đó chưa xác minh được độ khả dụng lịch sử. [Kiểm toán dữ liệu ngoại sinh](exogenous-point-in-time.md)

## Giao thức theo thời gian

Kỳ gốc và nhãn có thời điểm khả dụng giả định **00:00 ngày kế tiếp theo giờ Việt Nam (D+1)**. Ngày quan sát và mốc báo cáo là hai trường riêng. Train Validation chỉ nhận nhãn khả dụng trước 01/01/2026. Validation dùng các kỳ gốc từ 01/01 đến trước 01/07/2026 và cắt các nhãn chưa khả dụng trước 01/07. Chốt cấu hình theo MAE Validation gộp, rồi fit lại Ridge và LightGBM một lần mỗi tỉnh/kỳ với toàn bộ nhãn khả dụng trước 01/07. Test bắt đầu từ 01/07, các ngày cuối thiếu nhãn không tham gia chấm. Test đã được xem trong các nghiên cứu trước nên là **hồi cứu**.

Cả ba mô hình chấm trên cùng khóa. Độ phủ là 100% ở mỗi tập theo số khóa có nhãn và đủ điều kiện thời gian. Điểm gộp tính trực tiếp trên toàn bộ dòng, vì vậy một tỉnh nhiều mốc hơn có trọng số theo số mốc. Sai lệch có dấu là dự báo trừ thực tế. Cải thiện MAE là (MAE Naive − MAE mô hình) / MAE Naive × 100%. Nếu MAE bằng nhau, ưu tiên Naive, Ridge rồi LightGBM.

## Huấn luyện và cấu hình

- **Naive** lấy giá tại quan sát đầu vào, không fit tham số.
- **Ridge** fit riêng theo tỉnh. Đặc trưng là giá gốc, lag 1/7, trung bình và độ lệch chuẩn cửa sổ lùi 7 quan sát, chênh giá với lag 1. Điền median và chuẩn hóa chỉ học trên train. Grid alpha 1, 10, 100, 1000. Chọn alpha 1 cho cả hai kỳ.
- **LightGBM 4.6.0** dùng cùng đặc trưng, xử lý thiếu nguyên bản, seed 42, max depth 4, min child samples 25, learning rate 0,05 và chạy xác định một luồng. Grid 7/15 lá và 40/80 vòng. Cấu hình chọn là 7 lá ở +1, 15 lá ở +7, đều 80 vòng yêu cầu. Không early stopping. Số vòng thực tế theo từng tỉnh và lần fit nằm trong run.json. Môi trường gồm Python 3.12.5, pandas 2.2.3, numpy 2.1.2 và scikit-learn 1.9.1.

## Kết quả gộp bốn tỉnh

Sai số giá tính bằng đ/kg. Hai cột cải thiện so với Naive trên đúng tập tương ứng.

| Kỳ | Mô hình | Mẫu Val / Test | MAE Val | MAE Test | RMSE Test | Bias Test | Cải thiện Val | Cải thiện Test |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| +1 | Naive | 596 / 265 | 765,77 | 879,62 | 1.357,87 | −83,40 | 0,00% | 0,00% |
| +1 | Ridge | 596 / 265 | 778,85 | 887,60 | 1.373,55 | −132,30 | −1,71% | −0,91% |
| +1 | LightGBM | 596 / 265 | 3.749,47 | 960,01 | 1.384,51 | −18,42 | −389,63% | −9,14% |
| +7 | Naive | 572 / 241 | 2.057,69 | 1.724,90 | 2.158,27 | −335,68 | 0,00% | 0,00% |
| +7 | Ridge | 572 / 241 | 2.417,59 | 1.627,35 | 2.051,90 | −434,42 | −17,49% | +5,66% |
| +7 | LightGBM | 572 / 241 | 6.806,15 | 2.241,59 | 2.844,31 | −704,41 | −230,77% | −29,95% |

Naive thắng Validation ở cả hai kỳ. Test hồi cứu giữ Naive đứng đầu +1, còn Ridge đứng đầu +7 với MAE giảm 97,54 đ/kg. Bảng chứng minh thay đổi thứ hạng theo tập đánh giá. Chưa có kiểm định nguyên nhân hoặc tập đánh giá tiến cứu để kết luận thay mô hình phát hành. Bias Validation của LightGBM là +3.350,68 và +6.721,39 đ/kg ở +1/+7, cho thấy dự báo cao trên giai đoạn Validation này. Bảng theo tỉnh và RMSE/bias Validation nằm trong `metrics.csv`.

![MAE Test hồi cứu theo kỳ hạn, nguồn metrics.csv](../../output/ml/robusta_price_runs/20261203T004153-18b78911/test_mae.png)

## Trang dự báo và kiểm chứng

Cụm **Dự báo và hỗ trợ quyết định** có một trang **Dự báo giá cà phê Robusta** có giá hiện tại, dự báo đã phát hành, biểu đồ, lịch sử đối chiếu, bảng mô hình và thông tin lần chạy. Bảng thực nghiệm đọc một thư mục run hoàn chỉnh. Phần vận hành đọc `output/ml/bbw_forward_price.sqlite` ở chế độ SQLite `mode=ro`. Ngày và giờ phát hành hiển thị theo Việt Nam. `scored_at_utc` phân biệt đã đối chiếu và đang chờ. Điểm dự báo trên biểu đồ chỉ xuất hiện khi ledger ghi ngày đích. Nếu nhiều bản cùng đích, lấy bản phát hành mới nhất của tỉnh/kỳ đang xem.

Ledger giữ nguyên checksum sau khi huấn luyện. Dự báo chạy thử trên bốn chuỗi và hai kỳ lưu riêng trong `trial_forecasts.csv`, có run ID và ngày đích trống. Chưa có khoảng dự báo đã hiệu chỉnh cho run hoặc cho các bản ledger. Lần chạy này lưu dự báo và cấu hình tái lập. Naive được chọn nên không cần lưu đối tượng mô hình để tái tạo dự báo. AppTest xác nhận một trang dự báo duy nhất, bộ lọc, trường hợp thiếu artifact, trạng thái ngày đích và tự tính lại MAE/cải thiện theo tỉnh từ từng dòng.

## Tái lập

Từ thư mục gốc của checkout `feature/ml-decision-support`. Repo này có entry point thực tế là `dashboard/app.py`. Không tìm thấy README hoặc AGENTS.md trong checkout, nên đối chiếu lệnh chạy từ mã, `dashboard/requirements.txt`, `run_bbw_forward.ps1` và báo cáo ML1 trước đó. Bước dự báo thử không gọi script phát hành vào SQLite.

```powershell
python -m pip install --user --no-deps lightgbm==4.6.0
python -m src.ml.baselines.robusta_price_run --archive raw_data/coffee_2026-09-05 --reference-manifest output/ml/ml1_offline_report/input_manifest.csv --output output/ml/robusta_price_runs
python -m src.ml.audit.check_offline_demo
python -m streamlit run dashboard/app.py --server.address=127.0.0.1 --server.port=8501 --browser.gatherUsageStats=false
```

Thư mục `output/ml/robusta_price_runs/20261203T004153-18b78911` chứa `input_manifest.csv`, `run.json`, `dataset.csv`, `predictions.csv`, `metrics.csv`, `validation_grid.csv` và `trial_forecasts.csv`. Tệp `latest.txt` chuyển sang run mới sau khi toàn bộ đầu ra được ghi. Các run cũ tiếp tục nằm riêng.
