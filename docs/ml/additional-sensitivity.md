# Thử nghiệm độ nhạy cho hướng giá biến động và xuất khẩu

Các kết quả này kiểm tra quy trình dự báo trên dữ liệu lịch sử hiện có. Giá BBW được giả định khả dụng một ngày sau ngày quan sát. Số liệu Hải quan được giả định khả dụng từ đầu tháng thứ hai sau kỳ báo cáo. Các giả định áp dụng cho cả đặc trưng và nhãn, chưa thay thế lịch công bố và lịch sử phiên bản.

## Tái lập

```powershell
python -m src.ml.baselines.additional_sensitivity --price src/ml/datasets/price_dataset_v1.csv --trade infrastructure/source-data/nguoi2/trade --output output/ml/additional_sensitivity
```

Script đọc chuỗi giá của bốn tỉnh và dòng cà phê từ các CSV tổng quốc gia. Mô hình được fit lại đầu mỗi tháng với tập huấn luyện mở rộng. Chỉ dùng nhãn có thời điểm khả dụng giả định trước mốc huấn luyện. Hai phương án được đánh giá trên cùng kỳ dự báo.

| Bài toán | Baseline | Mô hình thử | Kết quả |
|---|---|---|---|
| ML2 hướng tăng +7 | Tỷ lệ tăng trong tập huấn luyện | Logistic Regression | Brier trung bình bốn tỉnh lần lượt 0,2522 và 0,2561 |
| ML2 giảm ít nhất 5% +7 | Tỷ lệ giảm mạnh trong tập huấn luyện | Logistic Regression | Brier trung bình bốn tỉnh lần lượt 0,0539 và 0,0566 |
| ML3 khối lượng +1 / +3 | Cùng tháng năm trước | Ridge | WAPE lần lượt 27,73% / 28,61% với baseline và 23,63% / 25,83% với Ridge |
| ML3 kim ngạch +1 / +3 | Cùng tháng năm trước | Ridge | WAPE lần lượt 28,79% / 29,12% với baseline và 33,17% / 38,00% với Ridge |
| ML4 biến động +7 | Độ lệch chuẩn của bảy log-return quá khứ | Ridge | MAE trung bình bốn tỉnh lần lượt 0,00609 và 0,00588 |

Độ biến động mục tiêu là độ lệch chuẩn mẫu của bảy log-return sau kỳ gốc. ML3 dự báo khối lượng bằng tấn và kim ngạch bằng nghìn USD cho toàn bộ cà phê xuất khẩu. Chỉ số PR-AUC được báo cáo theo average precision cho các nhóm có cả hai lớp.

`predictions.csv` lưu 3.145 kỳ dự báo, kèm mốc huấn luyện và thời điểm khả dụng giả định của nhãn cuối cùng dùng để fit. `metrics.csv` lưu 56 kết quả theo mục tiêu, địa bàn, kỳ hạn và mô hình. Lần chạy này kiểm tra được các mốc thời gian theo giả định, tính duy nhất của khóa dự báo và miền giá trị của xác suất. Kết quả chưa dùng để chọn mô hình chính thức.

Trang **Thử nghiệm dự báo** trong Streamlit đọc các kết quả ML1–ML4 từ `output/ml`. Nếu lưu ở thư mục khác, đặt `ROBUSTA_ML_OUTPUT` trỏ đến thư mục chứa `price_sensitivity` và `additional_sensitivity`. Trang hỗ trợ lọc địa bàn, kỳ hạn và tải CSV đang xem.

## Chọn mô hình theo thời gian

`holdout_comparison.csv` bổ sung một phép so sánh riêng cho 16 nhóm địa bàn, mục tiêu và kỳ hạn của ML2–ML4. Tập giữ lại bắt đầu ngày 01/07/2026 cho giá và 01/07/2025 cho xuất khẩu. Kết quả validation chỉ dùng các nhãn khả dụng theo giả định trước ngày bắt đầu tập giữ lại. Cách chọn dùng Brier Score cho xác suất và MAE cho giá trị liên tục. Nếu hai phương án bằng nhau, giữ baseline.

Validation chọn baseline ở 11 nhóm. Ridge được chọn cho biến động tại bốn tỉnh và kim ngạch xuất khẩu kỳ +1, nhưng có MAE cao hơn baseline trên tập giữ lại ở cả năm nhóm. Giữ các baseline làm mốc đánh giá cho lần thử tiếp theo. Đây là phép kiểm tra theo thời gian trên chuỗi đã được xem trong các thử nghiệm trước, nên cần một tập mới đã xác minh thời điểm khả dụng để nghiệm thu chính thức.
