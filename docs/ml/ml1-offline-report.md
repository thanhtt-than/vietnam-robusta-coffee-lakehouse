# Kết quả ML1 offline cho đồ án

## Phạm vi và nguồn dữ liệu

Phân tích chỉ đọc tệp trong thư mục dự án và các artifact cũ để kiểm tra nguồn gốc. Không lấy dữ liệu mới, không dùng sổ dự báo đã phát hành để huấn luyện, không kích hoạt đợt 60 kỳ. Tác vụ BBW tự động giữ trạng thái tạm dừng. [Phạm vi dữ liệu](data-scope.md)

| Tệp hoặc nhóm tệp | Dòng và khoảng dữ liệu | SHA-256 hoặc bằng chứng | Sử dụng |
|---|---|---|---|
| `raw_data/coffee_2026-09-05/req_*.json` | 31 tệp, 2.395 dòng hợp lệ theo bộ lọc nguồn và chuỗi. Sau làm sạch có 2.237 dòng, 15/11/2024–05/09/2026 | Mỗi tệp có checksum, số dòng và khoảng ngày trong `output/ml/ml1_offline_report/input_manifest.csv`. Các tệp đã có từ commit `37c6e8f` | Đầu vào trực tiếp của kết quả chính |
| `output/ml/ml1_offline_report/dataset.csv` | 2.237 dòng, 15/11/2024–05/09/2026 | `27d6bf030be336334a1e2826faf4c9d5784130733c2ff177a9dc2af23cad4ff0` | Tái dựng từ 31 JSON, có feature nội địa và nhãn +1/+7 |
| `src/ml/datasets/price_dataset_v1.csv` | 2.403 dòng, 15/11/2024–14/10/2026 | `51c44bdfaaa79883761aaeb4dfbec245837c76dafaeeC2e5bd622970e416cfc0` | Export từ Gold BBW. Xác minh đúng giá của 2.237/2.403 khóa từ JSON, chưa truy được các khóa còn lại về tệp người dùng cung cấp. Dùng đối chiếu artifact cũ, nằm ngoài kết quả chính |
| `infrastructure/source-data/nguoi2/fx/Exchange Rate USDVND.01012015to15112026.csv` | 3.215 ngày, 01/01/2015–15/11/2026 | `4b6c6bc85137797ee944e84793b86d9a86c07d3f570c7cfd660603bd10650390` | Nguồn trực tiếp của bản xuất FX. So từng ngày và giá Close sau parse dấu phẩy thập phân, khớp 3.215/3.215 |
| `output/ml/exogenous/fx.json` | 3.215 ngày, 01/01/2015–15/11/2026 | `84df8d36fb52b63834a9bd5356b76cdb32efa496e4f584161c935a409f941e3c` | Export Gold FX đã đối chiếu được CSV. Giờ công bố vẫn chưa chứng minh |
| `output/ml/exogenous/futures.json` | 4.755 ngày, 14/01/2008–04/09/2026. Sensitivity dùng 4.046 dòng PASS | `cd635e2d1c06e54f7e0b396183e4663eedd33c3ba20ff57a05dd7fc0b6a291ef` | Export Gold London futures. Chưa tìm thấy CSV lịch sử gốc tương ứng trong thư mục dự án để đối chiếu đầy đủ. Nằm ngoài kết quả chính |
| `raw_data/giacaphe_futures/robusta_arabica_history.jsonl` | 22 bài, 14/08/2026–05/09/2026 | `05264bb985fed53e84fbb7c6b7433a77dfa1116641f1f14bf213fc8385e5c2fa` | Tệp cục bộ từ commit `37c6e8f`, chỉ dùng đối chiếu đoạn futures ngắn, không dùng fit |

## Kết quả chính

Giữ duy nhất chuỗi `COFFEE/<tỉnh>`, đơn vị VND/kg. Bỏ lặp cùng giá và loại 9 khóa ngày/tỉnh có nhiều giá vì không xác minh được thứ tự phiên bản. Tập sạch gồm 562 dòng Đắk Lắk, 558 Đắk Nông, 559 Gia Lai và 558 Lâm Đồng. Có 0 khóa trùng. Nhãn +1/+7 là giá và ngày của quan sát hợp lệ thứ 1 hoặc thứ 7 sau kỳ gốc trong cùng chuỗi. Đã kiểm tra nhãn theo từng dòng với lịch đã sắp xếp, không nội suy ngày thiếu.

Naive dùng giá kỳ gốc. Ridge dùng giá gốc, lag 1/7, trung bình và độ lệch chuẩn của tối đa bảy quan sát trước, với StandardScaler fit trong mỗi fold và Ridge alpha 10. Hai mô hình dùng chung mốc. Fit lại theo tháng với cửa sổ mở rộng, chỉ nhận nhãn giả định khả dụng trước đầu tháng của fold. Validation bắt đầu 01/01/2026 và loại nhãn chưa khả dụng trước 01/07/2026. Các mốc từ 01/07/2026 là Test hồi cứu vì khoảng thời gian này đã được xem trong các lượt trước.

Bảng dưới dùng **giả định D+1** cho cả feature giá và nhãn, nghĩa là khả dụng từ 00:00 ngày kế tiếp theo lịch Việt Nam. Đây không phải lịch công bố đã xác minh. Chọn theo MAE Validation riêng từng tỉnh, kỳ hạn và giả định. Giá trị là MAE / RMSE, đơn vị đ/kg. Bảng đầy đủ cả D+0/D+1/D+2 nằm ở `output/ml/ml1_offline_report/metrics.csv`.

| Tỉnh | Kỳ | Trễ giả định | n Validation / Test | Validation Naive | Validation Ridge | Chọn | Test Naive | Test Ridge |
|---|---:|---|---:|---:|---:|---|---:|---:|
| Đắk Lắk | +1 | D+1 | 150 / 66 | 760,67 / 1.174,59 | 790,29 / 1.205,58 | Naive | 892,42 / 1.369,86 | 900,75 / 1.284,19 |
| Đắk Lắk | +7 | D+1 | 144 / 60 | 2.093,06 / 2.705,78 | 2.118,78 / 2.832,74 | Naive | 1.676,67 / 2.025,17 | 1.573,14 / 1.910,44 |
| Đắk Nông | +1 | D+1 | 147 / 65 | 776,19 / 1.197,42 | 806,44 / 1.220,79 | Naive | 869,23 / 1.361,84 | 889,38 / 1.274,55 |
| Đắk Nông | +7 | D+1 | 141 / 59 | 2.078,72 / 2.693,08 | 2.111,77 / 2.821,02 | Naive | 1.615,25 / 1.916,34 | 1.538,81 / 1.840,54 |
| Gia Lai | +1 | D+1 | 148 / 65 | 766,22 / 1.189,94 | 798,56 / 1.214,59 | Naive | 872,31 / 1.357,66 | 883,60 / 1.275,06 |
| Gia Lai | +7 | D+1 | 142 / 59 | 2.059,86 / 2.674,80 | 2.090,43 / 2.790,74 | Naive | 1.608,47 / 1.917,85 | 1.545,84 / 1.852,19 |
| Lâm Đồng | +1 | D+1 | 147 / 65 | 772,11 / 1.195,54 | 803,16 / 1.223,13 | Naive | 864,62 / 1.351,01 | 870,55 / 1.264,38 |
| Lâm Đồng | +7 | D+1 | 141 / 59 | 2.050,35 / 2.718,93 | 2.084,40 / 2.842,93 | Naive | 1.605,08 / 1.908,01 | 1.527,56 / 1.827,50 |

Naive có MAE Validation thấp hơn trong cả 24 tổ hợp tỉnh/kỳ/độ trễ. Trên Test đã xem, Ridge giảm MAE ở +7 tại cả bốn tỉnh của tập này. Kết quả Test cho thấy hành vi trên giai đoạn đó, không thay quyết định chọn theo Validation.

## Kết quả futures và FX cũ để tham khảo

Hai giả định cũ dùng nguồn futures khả dụng lúc 06:00 Việt Nam ở D+1/D+2 và FX lúc 00:00 D+1/D+2, tuổi dữ liệu tối đa bảy ngày. Dùng bản Gold BBW v1 có phần chưa truy nguồn và bản futures Gold không có tệp gốc trong thư mục. Thiếu hai mắt xích này nên bảng dưới chỉ tóm tắt artifact cũ, không dùng làm kết quả chính hoặc bằng chứng PIT. Không huấn luyện lại trên các bản xuất đó trong lượt này.

Ở cả D+1 và D+2, tập chung Validation có 599 mốc (+1) và 575 mốc (+7). Test có 292/396 mốc ở mỗi kỳ, tương ứng 73,74%. Cả năm cấu hình dùng đúng cùng 292 mốc trong từng so sánh Test. Số trong bảng là MAE / RMSE, đ/kg.

| Trễ | Kỳ | n Test chung | Naive | Ridge nội địa | Ridge + futures | Ridge + FX | Ridge + futures và FX |
|---|---:|---:|---:|---:|---:|---:|---:|
| D+1 | +1 | 292 | 842,12 / 1.318,66 | 860,49 / 1.236,54 | 869,80 / 1.233,24 | 870,38 / 1.245,77 | 861,50 / 1.226,40 |
| D+1 | +7 | 292 | 1.560,62 / 1.901,07 | 1.456,36 / 1.788,95 | 1.410,57 / 1.731,34 | 1.543,38 / 1.884,84 | 1.638,56 / 2.006,09 |
| D+2 | +1 | 292 | 842,12 / 1.318,66 | 860,49 / 1.236,54 | 866,32 / 1.235,13 | 868,32 / 1.239,77 | 862,71 / 1.231,81 |
| D+2 | +7 | 292 | 1.560,62 / 1.901,07 | 1.456,36 / 1.788,95 | 1.431,56 / 1.757,40 | 1.528,71 / 1.866,85 | 1.699,13 / 2.088,83 |

Đối chiếu futures offline lập lại kết quả 20/22 bài khớp hợp đồng 11/2026 khi chọn ngày giao dịch trước ngày ghi trên bài. Mức khớp này chỉ củng cố cách căn ngày trong đoạn đã kiểm tra. Loại giá và quy tắc roll xuyên suốt chuỗi vẫn chưa được xác minh. [Kiểm định point-in-time](exogenous-point-in-time.md) · [Đối chiếu futures](ml1-futures-compatibility.md)

## Tái lập

```powershell
python -m src.ml.baselines.ml1_offline_report --archive raw_data/coffee_2026-09-05 --output output/ml/ml1_offline_report
```

Dashboard ưu tiên artifact offline ở trang **Thử nghiệm dự báo**. Trang **Theo dõi dự báo BBW** tiếp tục đọc sổ phát hành riêng. Dữ liệu Gold, SQLite và holdout cũ giữ nguyên.
