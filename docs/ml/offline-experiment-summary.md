# Tổng hợp thực nghiệm offline ML1–ML4

## Dữ liệu và giao thức

- **ML1, ML2 và ML4:** 2,237 quan sát của bốn tỉnh từ 2024-11-15 đến 2026-09-05, tái dựng từ 31 JSON BBW và loại khóa xung đột. Kỳ hạn tính theo thứ tự báo giá của từng tỉnh. Validation bắt đầu 01/01/2026, Test bắt đầu 01/07/2026. Bảng tổng hợp dùng giả định D+1 theo giờ Việt Nam. ML1 có thêm D+0 và D+2 trong CSV gốc. [Manifest BBW](../../output/ml/ml1_offline_report/input_manifest.csv)
- **ML3:** 141 tháng liên tục từ 2015-01 đến 2026-09 của xuất khẩu cà phê tổng hợp Việt Nam, phạm vi ALL_MARKETS. Lấy số phát sinh tháng từ 12 CSV. Validation từ 01/2024, Test từ 07/2025, giả định khả dụng M+2 cho bản CSV. [Manifest ML3](../../output/ml/ml3_offline_report/input_manifest.csv)
- Các mô hình dùng chung mốc dự báo trong từng nhóm. Fit theo cửa sổ mở rộng theo tháng, lọc nhãn train chưa khả dụng trước cutoff và cắt các nhãn Validation chưa khả dụng trước ranh giới Test. Chọn mô hình trên Validation. Các giai đoạn Test đã được xem trước đây, nên toàn bộ bảng là kết quả hồi cứu.

## ML1 · Giá nội địa

Chọn theo MAE. Giá trị Test là **MAE / RMSE, đ/kg**. Naive được chọn trên Validation ở cả bốn tỉnh và hai kỳ hạn dưới D+1, cũng như D+0 và D+2. Ridge giảm MAE +7 trên Test D+1 ở cả bốn tỉnh. Futures/FX thuộc phân tích độ nhạy lịch sử với giới hạn truy nguồn và bằng chứng khả dụng. [Báo cáo ML1](ml1-offline-report.md) · [CSV chỉ số](../../output/ml/ml1_offline_report/metrics.csv)

| Tỉnh | Kỳ | n Val/Test | Chọn trên Val | Test Naive | Test Ridge |
|---|---|---|---|---|---|
| Đắk Lắk | +1 | 150/66 | Naive | 892.42 / 1,369.86 | 900.75 / 1,284.19 |
| Đắk Lắk | +7 | 144/60 | Naive | 1,676.67 / 2,025.17 | 1,573.14 / 1,910.44 |
| Đắk Nông | +1 | 147/65 | Naive | 869.23 / 1,361.84 | 889.38 / 1,274.55 |
| Đắk Nông | +7 | 141/59 | Naive | 1,615.25 / 1,916.34 | 1,538.81 / 1,840.54 |
| Gia Lai | +1 | 148/65 | Naive | 872.31 / 1,357.66 | 883.60 / 1,275.06 |
| Gia Lai | +7 | 142/59 | Naive | 1,608.47 / 1,917.85 | 1,545.84 / 1,852.19 |
| Lâm Đồng | +1 | 147/65 | Naive | 864.62 / 1,351.01 | 870.55 / 1,264.38 |
| Lâm Đồng | +7 | 141/59 | Naive | 1,605.08 / 1,908.01 | 1,527.56 / 1,827.50 |

## ML2 · Hướng tăng và giảm ít nhất 5% tại +7

Chọn theo Brier Score. Mỗi ô Test ghi **Brier / PR-AUC (Average Precision)**. Giá đứng yên là lớp âm. Test có 0/241 sự kiện giảm mạnh. PR-AUC để trống vì chỉ có một lớp và khả năng phát hiện giảm mạnh trên Test chưa đánh giá được. [Báo cáo ML2/ML4](ml24-offline-report.md) · [CSV chỉ số](../../output/ml/ml24_offline_report/metrics.csv) · [Số sự kiện theo fold](../../output/ml/ml24_offline_report/fold_counts.csv)

| Nhãn | Tỉnh | n Val/Test | Sự kiện Val/Test | Chọn trên Val | Test tần suất | Test Logistic |
|---|---|---|---|---|---|---|
| Tăng | Đắk Lắk | 145/61 | 71/32 | Tần suất train | 0.25382 / 0.47787 | 0.24459 / 0.65638 |
| Tăng | Đắk Nông | 142/60 | 69/30 | Tần suất train | 0.25329 / 0.44444 | 0.24689 / 0.59174 |
| Tăng | Gia Lai | 143/60 | 70/33 | Tần suất train | 0.25564 / 0.49545 | 0.24416 / 0.65247 |
| Tăng | Lâm Đồng | 142/60 | 70/33 | Tần suất train | 0.25469 / 0.49545 | 0.24222 / 0.68578 |
| Giảm ≥5% | Đắk Lắk | 145/61 | 11/0 | Tần suất train | 0.01836 / — | 0.01175 / — |
| Giảm ≥5% | Đắk Nông | 142/60 | 11/0 | Tần suất train | 0.01805 / — | 0.01181 / — |
| Giảm ≥5% | Gia Lai | 143/60 | 11/0 | Tần suất train | 0.01852 / — | 0.01249 / — |
| Giảm ≥5% | Lâm Đồng | 142/60 | 14/0 | Tần suất train | 0.02208 / — | 0.01574 / — |

## ML4 · Độ biến động tại +7

Nhãn là độ lệch chuẩn mẫu của bảy log-return nối tiếp sau kỳ gốc. Chọn theo MAE Validation. Mỗi ô ghi **MAE / RMSE** theo đơn vị log-return mỗi quan sát. Cột Δ là Ridge trừ baseline biến động lịch sử. [CSV chỉ số](../../output/ml/ml24_offline_report/metrics.csv)

| Tỉnh | n Val/Test | Chọn trên Val | Test lịch sử | Test Ridge | Δ Ridge − lịch sử |
|---|---|---|---|---|---|
| Đắk Lắk | 145/61 | Ridge | 0.00684 / 0.01037 | 0.00551 / 0.00783 | -0.00133 / -0.00254 |
| Đắk Nông | 142/60 | Ridge | 0.00741 / 0.01146 | 0.00611 / 0.00821 | -0.00130 / -0.00325 |
| Gia Lai | 143/60 | Ridge | 0.00745 / 0.01131 | 0.00585 / 0.00801 | -0.00160 / -0.00330 |
| Lâm Đồng | 142/60 | Ridge | 0.00740 / 0.01137 | 0.00629 / 0.00822 | -0.00111 / -0.00315 |

## ML3 · Xuất khẩu cà phê theo tháng

Chọn theo MAE Validation. Mỗi ô Test ghi **MAE / WAPE / sai lệch có dấu**. Sai lệch bằng trung bình dự báo trừ thực tế. Độ phủ tính trên 15 mốc dự kiến trong kỳ Test. Giả định M+2 chưa xác minh được lịch sử công bố của CSV. Kiểm toán thời điểm công bố chỉ đủ chấm Seasonal Naive trên tập con (+1 22/32, +3 16/30 mốc). Chưa có mốc đủ đồng thời đầu vào Ridge và thực tế đã xác minh. [Báo cáo ML3](ml3-offline-report.md) · [CSV chỉ số](../../output/ml/ml3_offline_report/metrics.csv) · [Audit theo mốc](../../output/ml/ml3_offline_report/availability_audit.csv)

| Chỉ tiêu | Kỳ (tháng) | n Val | Test đủ dữ liệu | Chọn trên Val | Test Seasonal Naive | Test Ridge |
|---|---|---|---|---|---|---|
| Lượng (tấn) | +1 | 15 | 14/15 (93.33%) | Seasonal Naive | 33,816.00 / 23.91% / -26,592.00 | 27,952.44 / 19.76% / -17,996.83 |
| Lượng (tấn) | +3 | 13 | 12/15 (80.00%) | Seasonal Naive | 35,311.00 / 23.50% / -26,883.00 | 31,850.91 / 21.20% / -19,858.67 |
| Kim ngạch (nghìn USD) | +1 | 15 | 14/15 (93.33%) | Ridge | 166,528.36 / 24.66% / -30,048.50 | 263,715.45 / 39.05% / +175,694.64 |
| Kim ngạch (nghìn USD) | +3 | 13 | 12/15 (80.00%) | Seasonal Naive | 171,130.00 / 24.24% / -11,903.50 | 323,161.78 / 45.77% / +237,884.06 |

## Decision Support · Sổ dự báo đã phát hành

Dashboard đọc bảng price_forecasts từ sổ [SQLite BBW](../../output/ml/bbw_forward_price.sqlite) ở chế độ chỉ đọc. Bảng dưới tổng hợp các mốc phát hành của sổ đang có. Dấu — ở MAE tương ứng chưa có mẫu đã chấm. Các số này thuộc sổ phát hành, còn các bảng ML phía trên thuộc thí nghiệm offline.

| Phát hành (giờ Việt Nam) | Kỳ quan sát | Phát hành | Đã chấm | Đang chờ | MAE (đ/kg) |
|---|---|---|---|---|---|
| 22/11/2026 20:39:58 | +1 | 4 | 4 | 0 | 0.00 |
| 22/11/2026 20:39:58 | +7 | 4 | 0 | 4 | — |
| 23/11/2026 22:38:26 | +1 | 4 | 0 | 4 | — |
| 23/11/2026 22:38:26 | +7 | 4 | 0 | 4 | — |

## Demo tích hợp

[Kịch bản 5 phút và lệnh PowerShell](offline-demo-script.md). Khi bảo vệ, nêu giả định D+1/M+2, Test hồi cứu, số sự kiện giảm mạnh bằng 0 trên Test và giới hạn khả dụng ML3. Mẫu đã chấm từ sổ BBW còn nhỏ, cần đọc cùng số dự báo đã phát hành và đang chờ.
