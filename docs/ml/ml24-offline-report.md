# Nghiệm thu offline ML2 và ML4

Dữ liệu dùng chung với [báo cáo ML1](ml1-offline-report.md). Mã đối chiếu tên, SHA-256, số dòng và ngày của từng tệp với manifest ML1 trước khi fit. 31 JSON trong `raw_data/coffee_2026-09-05` cho 2.395 dòng qua bộ lọc và 2.237 khóa duy nhất sau làm sạch, từ 15/11/2024 đến 05/09/2026. Chỉ dùng chuỗi `COFFEE/<tỉnh>`, VND/kg. Bỏ bản ghi lặp cùng giá và toàn bộ 9 khóa ngày/tỉnh có giá xung đột. Thứ tự +7 tính trên chuỗi hợp lệ còn lại của từng tỉnh, không nội suy.

## Nhãn, thời gian và tập đánh giá

- **ML2:** tăng khi giá ở quan sát thứ bảy lớn hơn giá gốc. Giảm mạnh khi giá ở quan sát thứ bảy nhỏ hơn hoặc bằng 95% giá gốc. Giá bằng nhau là lớp âm cho cả hai bài toán. Validation có 13 giá đứng yên, Test có 5.
- **ML4:** độ lệch chuẩn mẫu của bảy log-return liền nhau từ giá gốc đến quan sát thứ bảy, với mẫu số 6 trong phương sai và đơn vị log-return mỗi quan sát. Baseline dùng bảy log-return kết thúc tại kỳ gốc. Đã kiểm tra độc lập từng nhãn bằng cửa sổ trượt tám giá của đúng tỉnh, đồng thời so ngày và giá mục tiêu với bộ dựng ML1.
- Loại 28 mốc cuối do thiếu đủ bảy bước tương lai, 28 mốc đầu do thiếu lịch sử tính feature, 1.340 mốc trước Validation chỉ dùng làm lịch sử huấn luyện, và 28 mốc cuối Validation có nhãn chưa khả dụng trước Test. `calendar_audit.csv` liệt kê từng mốc và lý do. Tất cả mô hình dùng chung 572 mốc Validation và 241 mốc Test.
- Giả định giá và nhãn khả dụng từ 00:00 tại Việt Nam vào D+1. Đây là giả định vì chưa có giờ công bố xác minh được. Validation từ 01/01/2026, Test từ 01/07/2026 theo kỳ gốc giả định. Fit cửa sổ mở rộng mỗi tháng, chỉ dùng mốc có nhãn khả dụng **trước** đầu tháng. Tập Test này đã được xem trong các lượt trước, nên kết quả là hồi cứu.
- Dùng giá gốc, lag 1/7, trung bình và độ lệch chuẩn của 7 giá trước, cùng biến động lịch sử. StandardScaler chỉ fit trên train. ML2 so tần suất sự kiện theo train của mỗi fold với Logistic Regression mặc định L2, C=1. ML4 dùng Ridge alpha 10, chặn đầu ra ở 0. Chọn theo Brier Score hoặc MAE Validation cho từng tỉnh và chỉ tiêu. Không thử ngưỡng cảnh báo.

## ML2 hướng giá và rủi ro giảm mạnh

Mỗi ô điểm là **Brier / PR-AUC (Average Precision)**. Brier thấp hơn tốt hơn, AP cao hơn tốt hơn. Dấu **—** là PR-AUC không xác định vì tập chỉ có một lớp. `fold_counts.csv` được ghi trước khi fit, có số mẫu, sự kiện và giá đứng yên của train và tập đánh giá theo từng tỉnh, split và fold. Tất cả fold train có hai lớp. Có 23/32 fold tỉnh-tháng của bài toán giảm mạnh chỉ có một lớp ở tập đánh giá, gồm 12/12 fold Test. Cờ nằm trong `metrics_by_fold.csv`.

| Chỉ tiêu | Tỉnh | Mẫu Val/Test | Sự kiện Val/Test | Val tần suất | Val Logistic | Test tần suất | Test Logistic |
|---|---|---:|---:|---:|---:|---:|---:|
| Tăng | Đắk Lắk | 145/61 | 71/32 | 0.25147 / 0.47384 | 0.26548 / 0.55732 | 0.25382 / 0.47787 | 0.24459 / 0.65638 |
| Tăng | Đắk Nông | 142/60 | 69/30 | 0.25158 / 0.44885 | 0.27089 / 0.49810 | 0.25329 / 0.44444 | 0.24689 / 0.59174 |
| Tăng | Gia Lai | 143/60 | 70/33 | 0.25192 / 0.45085 | 0.26827 / 0.52036 | 0.25564 / 0.49545 | 0.24416 / 0.65247 |
| Tăng | Lâm Đồng | 142/60 | 70/33 | 0.25170 / 0.48158 | 0.26548 / 0.57076 | 0.25469 / 0.49545 | 0.24222 / 0.68578 |
| Giảm ≥5% | Đắk Lắk | 145/61 | 11/0 | 0.07636 / 0.19594 | 0.08666 / 0.13161 | 0.01836 / — | 0.01175 / — |
| Giảm ≥5% | Đắk Nông | 142/60 | 11/0 | 0.07712 / 0.19594 | 0.08246 / 0.13814 | 0.01805 / — | 0.01181 / — |
| Giảm ≥5% | Gia Lai | 143/60 | 11/0 | 0.07713 / 0.19594 | 0.08683 / 0.13122 | 0.01852 / — | 0.01249 / — |
| Giảm ≥5% | Lâm Đồng | 142/60 | 14/0 | 0.09381 / 0.17796 | 0.10026 / 0.15192 | 0.02208 / — | 0.01574 / — |

Validation chọn **tần suất train** cho cả tám nhóm theo Brier. Logistic có AP cao hơn cho hướng tăng ở bốn tỉnh trên Validation, cho thấy sự khác biệt giữa khả năng xếp hạng và chất lượng xác suất. Test giảm mạnh có **0/241 sự kiện**, nên Brier chỉ phản ánh dự báo ở mốc âm. Khả năng nhận diện đợt giảm mạnh trên Test vẫn chưa đánh giá được.

## ML4 độ biến động

Mỗi ô điểm là **MAE / RMSE** theo đơn vị log-return mỗi quan sát.

| Tỉnh | Mẫu Val/Test | Validation lịch sử | Validation Ridge | Test lịch sử | Test Ridge |
|---|---:|---:|---:|---:|---:|
| Đắk Lắk | 145/61 | 0.00693 / 0.00858 | 0.00587 / 0.00660 | 0.00684 / 0.01037 | 0.00551 / 0.00783 |
| Đắk Nông | 142/60 | 0.00693 / 0.00857 | 0.00583 / 0.00664 | 0.00741 / 0.01146 | 0.00611 / 0.00821 |
| Gia Lai | 143/60 | 0.00699 / 0.00862 | 0.00595 / 0.00672 | 0.00745 / 0.01131 | 0.00585 / 0.00801 |
| Lâm Đồng | 142/60 | 0.00687 / 0.00853 | 0.00597 / 0.00679 | 0.00740 / 0.01137 | 0.00629 / 0.00822 |

Validation chọn **Ridge** theo MAE cho cả bốn tỉnh. Ridge giảm cả MAE và RMSE ở mỗi tỉnh trên Test hồi cứu. Kết luận áp dụng cho bốn chuỗi BBW và khoảng thời gian đã kiểm tra, dưới giả định D+1.

## Tái lập và xem kết quả

```powershell
python -m src.ml.baselines.ml24_offline_report --archive raw_data/coffee_2026-09-05 --manifest output/ml/ml1_offline_report/input_manifest.csv --output output/ml/ml24_offline_report
```

Thư mục đầu ra gồm `metrics.csv`, `metrics_by_fold.csv`, `fold_counts.csv`, `predictions.csv`, `calendar_audit.csv` và `input_manifest.csv`. Dashboard **Risk & Volatility** hiển thị kết quả từ các bảng offline và ghi rõ Test hồi cứu. **Theo dõi dự báo BBW** vẫn là sổ dự báo đã phát hành. Lệnh tái lập chỉ đọc JSON và manifest để tạo artifact offline.
