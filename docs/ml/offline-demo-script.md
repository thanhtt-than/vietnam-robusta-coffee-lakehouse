# Kịch bản demo tích hợp 5 phút

| Thời gian | Thao tác | Lời dẫn |
|---|---|---|
| 0:00–0:45 | Mở [báo cáo tổng hợp](offline-experiment-summary.md) và hai manifest tại phần nguồn dữ liệu. | Mỗi kết quả đều truy được về tệp trong dự án. BBW gồm bốn chuỗi tỉnh, còn ML3 dùng số phát sinh tháng của xuất khẩu cà phê tổng hợp toàn quốc. |
| 0:45–1:40 | Vào **Kết quả kiểm thử → Giá nội địa → D+1 → Gia Lai → +7**. Đọc bảng Validation và Test. | D+1 là thời gian khả dụng giả định. +7 là bảy báo giá. Naive thắng theo MAE Validation. Ridge có MAE thấp hơn trên Test hồi cứu ở +7. Futures/FX thuộc phân tích độ nhạy lịch sử. |
| 1:40–2:45 | Vào **Kết quả kiểm thử**. Chọn **Giảm ít nhất 5%**, rồi **Độ biến động**, cùng tỉnh. | Baseline xác suất được chọn theo Brier. Test giảm mạnh có 0/241 sự kiện, vì vậy phần PR-AUC để trống. Với độ biến động, Ridge được chọn trên Validation. Hai số Δ âm biểu thị sai số thấp hơn baseline lịch sử trên Test của tỉnh đang xem. |
| 2:45–3:50 | Vào **Xuất khẩu cà phê**. Chọn **Khối lượng xuất khẩu**, lần lượt +1 và +3 tháng. Đổi sang **Kim ngạch xuất khẩu**. | Đọc biểu đồ theo tấn hoặc nghìn USD. Mở Kết quả kiểm thử để xem MAE, WAPE và dấu sai lệch. Bảng so sánh dùng giả định M+2 và Test hồi cứu. Độ phủ là 14/15 ở +1 và 12/15 ở +3. Kiểm toán công bố chỉ đủ chấm Seasonal Naive trên một tập con. |
| 3:50–5:00 | Vào **Dự báo giá cà phê**, chọn tỉnh, kỳ hạn và bản phát hành, rồi đọc giá và trạng thái. Sang **Theo dõi dự báo**, lọc Đắk Lắk và +1, sau đó chọn +7. | Các trang thử nghiệm phía trước dùng CSV đánh giá offline. Hai trang này đọc các dự báo đã phát hành từ SQLite. Tại thời điểm nghiệm thu có 16 dự báo, 4 đã chấm và 12 đang chờ. MAE +1 bằng 0 đ/kg trên bốn dự báo đã chấm của đợt đầu. +7 vẫn chờ. |

## PowerShell

Chạy từ thư mục gốc của checkout `feature/ml-decision-support`. Các lệnh huấn luyện ghi vào thư mục tạm để giữ nguyên artifact nghiệm thu. AppTest dùng artifact hiện có và mở SQLite ở chế độ chỉ đọc.

```powershell
git branch --show-current
$env:PYTHONDONTWRITEBYTECODE = '1'
$demo = Join-Path ([IO.Path]::GetTempPath()) ('robusta-demo-' + [guid]::NewGuid())
python -m src.ml.baselines.ml1_offline_report --archive raw_data/coffee_2026-09-05 --output "$demo/ml1_offline_report"
python -m src.ml.baselines.ml24_offline_report --archive raw_data/coffee_2026-09-05 --manifest "$demo/ml1_offline_report/input_manifest.csv" --output "$demo/ml24_offline_report"
python -m src.ml.baselines.ml3_offline_report --trade infrastructure/source-data/nguoi2/trade --catalog docs/ml/customs-release-evidence.csv --legacy output/ml/additional_sensitivity/predictions.csv --output "$demo/ml3_offline_report"
python -m src.ml.audit.check_offline_demo
$env:ROBUSTA_ML_OUTPUT = (Resolve-Path 'output/ml').Path
python -m streamlit run dashboard/app.py --server.address=127.0.0.1 --server.port=8501 --server.headless=true --browser.gatherUsageStats=false
```

Mở [dashboard cục bộ](http://127.0.0.1:8501). Nếu Streamlit đã chạy từ đúng checkout, tải lại tab trình duyệt.

## Biên bản AppTest

| Trang | Kết quả kiểm tra |
|---|---|
| Dự báo giá cà phê | PASS · Đối chiếu giá, giờ phát hành Việt Nam, tình trạng đã có thực tế hoặc đang chờ. |
| Theo dõi dự báo | PASS · Bộ lọc Đắk Lắk +1/+7, MAE +1 và thông báo chưa chấm ở +7. |
| Rủi ro và biến động | PASS · Ba biểu đồ khớp CSV và có nhãn kiểm thử lịch sử. |
| Xuất khẩu cà phê | PASS · Bốn tổ hợp chỉ tiêu/kỳ hạn khớp CSV và có nhãn M+2. |
| Kết quả kiểm thử | PASS · Chỉ số ML1–ML4, bảng theo đợt kiểm thử, audit và tải CSV. |

Cả năm trang có thông báo khi thư mục kết quả trống. SHA-256 sổ SQLite giữ nguyên trước và sau AppTest.
