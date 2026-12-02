# ML3 offline · Dự báo xuất khẩu cà phê Việt Nam

## Nguồn và phạm vi

Chuỗi **ALL_MARKETS** là xuất khẩu cà phê tổng hợp của Việt Nam, đơn vị tấn và nghìn USD. Đầu vào là 12 CSV năm 2015–2026 do người dùng cung cấp trong `infrastructure/source-data/nguoi2/trade` (lịch sử Git `6c8597b`). Dùng dòng **Cà phê** duy nhất của từng bảng tổng quốc gia và cặp lượng/kim ngạch dưới tiêu đề **Tháng N**. Các tháng trong tiêu đề phải liên tục từ tháng 1. Các cột lũy kế và thị trường thành phần nằm ngoài phép đọc. Sau kiểm tra còn **141/141 tháng**, từ 01/2015 đến 09/2026, không có tháng khuyết trong khoảng, khóa trùng, giá trị xung đột hoặc giá trị không dương.

`input_manifest.csv` ghi đường dẫn, SHA-256, phạm vi tháng, số dòng sử dụng, đơn vị và phiên bản/ngày công bố khi có. `monthly_series.csv` gắn từng kỳ với CSV gốc. Cả **141/141 tháng** khớp cột số liệu dự án trong danh mục bằng chứng sau khi đổi nghìn USD sang USD. **124/124 dòng VN** của bản xuất dự báo cũ khớp giá trị thực, dự báo, mốc fit và thời điểm nhãn trên lần tái lập. Các nhóm giá BBW trong tệp cũ nằm ngoài phép so này.

## Phiên bản và khả dụng

Phân tích độ nhạy dùng một bản hiện có trong CSV cho mỗi tháng, gồm cả giá trị thực tế để chấm. CSV gắn nhãn sơ bộ, nhưng chưa xác minh được ngày công bố hoặc cờ điều chỉnh của đúng phiên bản CSV. Bản tổng hợp có thể phản ánh điều chỉnh sau công bố đầu tiên. Áp dụng giả định **00:00 đầu tháng M+2 giờ Việt Nam** cho cả đầu vào và nhãn của kỳ M. Đây là giả định mô phỏng, kể cả ở những tháng có XLS với số liệu tương ứng được đăng muộn hơn. Bốn XLS cục bộ chỉ dùng đối chiếu audit công bố, không dùng để fit kết quả độ nhạy.

Kỳ gốc là ngày 1 mỗi tháng theo giờ Việt Nam. Seasonal Naive dùng tháng mục tiêu lùi 12 tháng. Ridge alpha 10 dùng giá trị theo từng chỉ tiêu ở lag 2, 3, 12 tháng và giá trị Seasonal Naive. Feature phải khả dụng tại kỳ gốc. StandardScaler và Ridge fit lại mỗi tháng trên cửa sổ mở rộng, chỉ nhận nhãn khả dụng **trước** mốc fit. Chọn mô hình theo MAE Validation riêng từng chỉ tiêu/kỳ hạn, hòa thì chọn Seasonal Naive. Validation từ 01/2024 đến trước 07/2025 và loại nhãn chưa khả dụng trước ranh giới Test. Kỳ Test này đã được xem, nên kết quả là **hồi cứu**.

Phần kiểm toán có bằng chứng dùng bản đầu vào mới nhất sẵn có tại kỳ gốc và bản thực tế **sớm nhất đã xác minh trong kho** khả dụng sau kỳ gốc, trước mốc chốt 00:00 ngày 24/11/2026 UTC+07. Ngày đăng có độ chính xác đến ngày được quy về 00:00 ngày hôm sau giờ Việt Nam. Bản thực tế là số gốc từ các XLS tổng hợp có sẵn, có thể đã bao gồm điều chỉnh. Ngày điều chỉnh và việc đó có phải bản sơ bộ đầu tiên vẫn chưa xác minh. SHA-256 các XLS được kiểm tra với danh mục. Kết quả kiểm tra đọc tệp giữ nguyên tập con Seasonal Naive đã báo cáo, **22/32** mốc +1 và **16/30** mốc +3. Có **0/32** và **0/30** mốc đủ đồng thời các lag Ridge, giá trị Seasonal Naive và bản thực tế có bằng chứng, nên đối sánh Ridge point-in-time bị chặn. `availability_audit.csv` ghi từng lag thiếu, tháng tham chiếu và bản thực tế. Các tháng tham chiếu 01–04/2024 và 04/2025 cần bản phát hành sớm hơn bản tổng hợp. Các kỳ mục tiêu 01–03/2026 còn thiếu bản thực tế đủ bằng chứng cho những mốc tương ứng. [Audit và tập con đã công bố](acceptance-status.md#backtest-point-in-time-trên-tập-con)

## Kết quả phân tích độ nhạy

MAE Validation liệt kê theo thứ tự **Seasonal Naive / Ridge**. Mỗi nhóm Test dùng chung các kỳ gốc. Độ phủ dùng mẫu số là 15 kỳ gốc dự kiến 07/2025–09/2026. Thiếu kỳ mục tiêu 10/2026 ở +1 và 10–12/2026 ở +3. Số mốc Validation là 15/18 ở +1 và 13/18 ở +3 vì quy tắc cắt nhãn. Một ô Test trình bày **MAE / WAPE / sai lệch có dấu**. Sai lệch là trung bình dự báo trừ thực tế, cùng đơn vị với MAE.

| Chỉ tiêu | Kỳ hạn | MAE Validation | Chọn theo Validation | Test có kết quả | Test Seasonal Naive | Test Ridge |
|---|---:|---:|---|---:|---:|---:|
| Khối lượng (tấn) | +1 | 35.309,93 / 35.581,47 | Seasonal Naive | 14/15 · 93,33% | 33.816 / 23,91% / −26.592 | 27.952 / 19,76% / −17.997 |
| Khối lượng (tấn) | +3 | 35.923,85 / 41.172,38 | Seasonal Naive | 12/15 · 80,00% | 35.311 / 23,50% / −26.883 | 31.851 / 21,20% / −19.859 |
| Kim ngạch (nghìn USD) | +1 | 163.354,33 / 155.090,24 | Ridge | 14/15 · 93,33% | 166.528 / 24,66% / −30.049 | 263.715 / 39,05% / +175.695 |
| Kim ngạch (nghìn USD) | +3 | 166.772,31 / 176.944,94 | Seasonal Naive | 12/15 · 80,00% | 171.130 / 24,24% / −11.904 | 323.162 / 45,77% / +237.884 |

Ridge giảm MAE khối lượng trên Test hồi cứu, trong khi quy tắc Validation chọn Seasonal Naive ở cả hai kỳ hạn. Với kim ngạch +1, Ridge được chọn trên Validation nhưng sai số lớn hơn trên Test. Bảng phản ánh phạm vi thời gian, snapshot và giả định M+2 đã nêu.

## Tái lập và dashboard

```powershell
python -m src.ml.baselines.ml3_offline_report --trade infrastructure/source-data/nguoi2/trade --catalog docs/ml/customs-release-evidence.csv --legacy output/ml/additional_sensitivity/predictions.csv --output output/ml/ml3_offline_report
```

Các bảng nằm tại `output/ml/ml3_offline_report`. `metrics.csv` chứa chỉ số đầy đủ, `origin_coverage.csv` ghi lý do từng mốc nằm ngoài tập so sánh, `release_versions.csv` giữ metadata bằng chứng và `predictions.csv` ghi từng dự báo. AppTest đối chiếu **Export Forecast** với CSV cho cả bốn nhóm, bao gồm đơn vị, kỳ hạn theo tháng, độ phủ, sai số và nhãn phân tích độ nhạy/Test hồi cứu.
