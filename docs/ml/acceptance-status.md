# Trạng thái nghiệm thu ML1 đến ML4

Cập nhật ngày 23/11/2026 theo giờ Việt Nam.

## Chấm dự báo BBW

Job chạy thành công và lưu 15 dòng báo giá cho cửa sổ 20–22/11. Tệp phiên bản có 2.592 dòng. Trong đó, 20 phiên bản của bốn tỉnh có mốc ghi nhận trực tiếp từ API. Ngày quan sát gần nhất là 22/11, trùng ngày đầu vào của tám dự báo phát hành lúc 20:39 ngày 22/11.

Lần kiểm tra sau khi đối chiếu Hải quan vẫn thấy ngày quan sát mới nhất là 22/11. Chưa có báo giá sau kỳ gốc để kích hoạt lượt chấm mới.

Lượt kiểm tra DM16 và Airflow chạy BBW lúc 23:56 ngày 22/11 với `--score-only`. API trả 15 dòng ngày 20–22/11. Danh mục phiên bản tăng lên 2.600, ngày quan sát mới nhất vẫn là 22/11. Sổ giữ đúng tám dự báo gốc, không phát hành thêm.

| Kỳ hạn | Đã chấm / đã phát hành | PENDING | MAE (đ/kg) |
|---|---:|---:|---:|
| +1 | 4 / 4 | 0 | 0,00 |
| +7 | 0 / 4 | 4 | Chưa có |

Lượt `--score-only` ngày 23/11 thu 15 báo giá trong cửa sổ 21–23/11. Bốn dự báo +1 cùng có ngày mục tiêu 23/11. Giá thực tế trùng giá baseline ở cả bốn tỉnh. Lần chạy lại không chấm thêm hay sửa dự báo gốc. Kết quả bốn điểm chỉ xác minh lượt chấm đầu tiên.

Sổ SQLite ghép mỗi dự báo với đúng tỉnh và mã chuỗi được truy vết từ phiên bản đầu vào. Giá đối chiếu lấy từ lần hệ thống ghi nhận đầu tiên của ngày mục tiêu, theo thứ tự các ngày quan sát mới sau lúc phát hành. Khi lần thu đầu chứa nhiều mức giá cho cùng chuỗi và ngày, dự báo giữ trạng thái `PENDING`. Sổ lưu ngày quan sát mục tiêu, thời điểm thu nhận, phiên bản và giá thực tế. Cột sai số tuyệt đối được SQLite tính từ giá thực tế và giá dự báo gốc. Khóa tỉnh/ngày đầu vào/kỳ hạn và việc chỉ chấm dòng `PENDING` bảo vệ bản ghi khi chạy lại.

## Danh mục công bố Hải quan

[Danh mục bằng chứng](customs-release-evidence.csv) có đủ 141 kỳ của chuỗi tổng quốc gia từ 01/2015 đến 09/2026. Hai PDF Hải quan dùng bảng **14B/TCHQ, Statistics of Main Exports by Month**, dòng **4, Coffee**, cột **Reporting month**. Bảng có cột lũy kế riêng. CSV dự án dùng bảng **Trị giá và mặt hàng xuất khẩu sơ bộ các tháng năm 2026**, dòng **Cà phê** (dòng 34 của tệp), cột **Tháng 4** hoặc **Tháng 5**. Hai nguồn đều là tổng xuất khẩu cà phê của Việt Nam. Phân tổ riêng Robusta là `UNVERIFIED`.

| Kỳ | PDF sơ bộ, tấn / USD | CSV dự án, tấn / nghìn USD | CSV sau quy đổi, USD | Chênh CSV trừ PDF, tấn / USD |
|---|---:|---:|---:|---:|
| 04/2026 | 189.894 / 822.538.422 | 192.207 / 830.776 | 830.776.000 | +2.313 / +8.237.578 |
| 05/2026 | 143.009 / 639.393.552 | 143.388 / 640.636 | 640.636.000 | +379 / +1.242.448 |

PDF ghi **Preliminary** và tên tệp có mã **SB**. Ngày 07/05 và 04/06/2026 được lấy từ đường dẫn PDF. Ngày công bố của đúng phiên bản PDF, ngày điều chỉnh và lý do chênh lệch vẫn là `UNVERIFIED`. [PDF tháng 4](https://files.customs.gov.vn/CustomsCMS/TONG_CUC/2026/5/7/2026-t4-2x%28ta-sb%29.pdf) · [PDF tháng 5](https://files.customs.gov.vn/CustomsCMS/TONG_CUC/2026/6/4/2026-t5-2x%28ta-sb%29.pdf)

### Truy nguồn bản CSV tháng 4 và tháng 5 năm 2026

Bài **Số liệu xuất, nhập khẩu các tháng năm 2026** của Cục Thống kê ghi ngày đăng **22/10/2026**, kỳ tham chiếu **9/2026**, và liên kết trực tiếp đến `V01-2026-7.xls`. Tiêu đề trong XLS trùng tiêu đề CSV. Cả 20 ô số của dòng **Cà phê**, trang tính `1`, dòng 14, khớp CSV sau khi làm tròn về số nguyên theo đơn vị gốc. Ngày 22/10 được xác minh cho **bản tổng hợp chín tháng có nội dung đã đối chiếu**. Ngày đầu tiên công bố số liệu riêng tháng 4 và tháng 5 vẫn là `UNVERIFIED`. Phần `2026/03` trong URL được ghi riêng. [Bài công bố](https://www.nso.gov.vn/du-lieu-va-so-lieu-thong-ke/2026/03/so-lieu-xuat-nhap-khau-cac-thang-nam-2026/) · [Tệp đính kèm](https://www.nso.gov.vn/wp-content/uploads/2026/03/V01-2026-7.xls)

| Kỳ | XLS Cục Thống kê | CSV dự án | Chênh CSV trừ XLS |
|---|---:|---:|---:|
| 04/2026 | 192.207 tấn / 830.775.571 USD | 192.207 tấn / 830.776.000 USD | 0 tấn / +429 USD |
| 05/2026 | 143.388 tấn / 640.636.316 USD | 143.388 tấn / 640.636.000 USD | 0 tấn / −316 USD |

Tệp cùng tên trong `nguoi2.zip`, bản giải nén và đối tượng MinIO có cùng SHA-256. Bản Git ở commit `6c8597b` và bản làm việc có cùng nội dung sau chuẩn hóa xuống dòng. MinIO ghi `Last-Modified` lúc **16:55:39 ngày 20/11/2026 giờ Việt Nam** cho đúng đối tượng. Log Spark ghi snapshot Bronze lúc **17:36:45** cùng ngày. Code Bronze chỉ đọc từ MinIO. Metadata đối tượng và log đã kiểm tra chỉ xác nhận mốc trong dự án. Thời điểm tải từ cổng công bố vẫn là `UNVERIFIED`.

### Độ phủ theo thời điểm dự báo ML3

[Bản XLS đã đối chiếu](evidence/V01-2026-7.xls) được lưu theo phiên bản và xác minh bằng SHA-256 khi chạy kiểm tra. Với bản chỉ có ngày đăng, quy ước thận trọng là dữ liệu khả dụng từ **00:00 ngày kế tiếp theo giờ Việt Nam**. Hai kỳ đã đối chiếu có mốc khả dụng theo quy ước là **23/10/2026 00:00**.

Kiểm tra đọc các kỳ `ALL_MARKETS` đã kết thúc trước tháng của từng `forecast_origin` trong tệp dự báo cũ. Hai mục tiêu lượng và kim ngạch chia sẻ mốc dự báo nên mỗi mốc chỉ tính một lần trong mỗi kỳ hạn. Số trong bảng là tổng theo cặp kỳ dữ liệu và mốc dự báo.

| Kỳ hạn | Số mốc dự báo | Kỳ khả dụng | Chỉ có bản công bố muộn | Chưa xác minh | Độ phủ |
|---|---:|---:|---:|---:|---:|
| +1 tháng | 32 | 204 | 109 | 3.639 | 204 / 3.952 (5,16%) |
| +3 tháng | 30 | 180 | 105 | 3.390 | 180 / 3.675 (4,90%) |

Đối chiếu thêm [XLS năm 2024](evidence/V01-2024-7.xls), cả 12 tháng khớp lượng và kim ngạch CSV sau làm tròn. Bài đăng ghi 06/03/2025, do đó bộ này khả dụng từ 00:00 ngày 07/03/2025 theo quy ước. Kiểm tra biên tháng 10/2026 xác nhận 12 kỳ khả dụng trước và trong ngày đăng bản 9/2026, tăng lên 14 kể từ 23/10 00:00. [Bài Cục Thống kê](https://www.nso.gov.vn/du-lieu-va-so-lieu-thong-ke/2024/03/so-lieu-xuat-nhap-khau-cac-thang-nam-2024/)

Đếm riêng đầu vào Seasonal Naive theo tháng mục tiêu lùi 12 tháng, **8/32 mốc +1** và **6/30 mốc +3** có đủ một giá trị đầu vào đã xác minh. Bốn mốc +1 và sáu mốc +3 chỉ có bản công bố muộn. 20 mốc +1 và 18 mốc +3 còn thiếu bằng chứng. Danh sách ưu tiên truy nguồn có trong kết quả JSON. Chưa đủ điều kiện chấm backtest theo thời điểm vì còn thiếu quy tắc chọn và bằng chứng phiên bản nhãn thực tế.

Quy tắc đề xuất để chấm chọn bản `ALL_MARKETS` sớm nhất trong kho bằng chứng có tệp khớp và khả dụng sau lúc phát hành dự báo, trước hoặc đúng mốc chốt kiểm toán. Khi kiểm toán các mốc đóng băng, không thay phiên bản đó bằng số liệu sửa sau. Đầu vào Seasonal Naive dùng bản tháng tham chiếu mới nhất đã khả dụng lúc phát hành. Ngày công bố chỉ có ngày sử dụng quy ước 00:00 ngày tiếp theo theo giờ Việt Nam. Bản đầu tiên tìm thấy trong kho bằng chứng có thể muộn hơn lần công bố đầu tiên.

Tại mốc chốt 22/11/2026 23:52:54 UTC+07, kỳ +1 có 8/32 mốc đủ đầu vào và 13/32 có bản thực tế; kỳ +3 có 6/30 đủ đầu vào và 11/30 có bản thực tế. Giao của hai điều kiện bằng **0/32** và **0/30**. Kiểm tra chỉ đọc ghi riêng tháng mục tiêu, tháng tham chiếu và mốc khả dụng của hai phía.

Ngày 23/11, kiểm tra nhắm vào tám tháng mục tiêu 05–12/2025 đang chặn 14 cặp kỳ hạn/mốc. [Bản XLS 2025](evidence/V01-2025-13.xls) khớp lượng và kim ngạch của đủ 12 tháng sau làm tròn. Bài đăng ngày 25/03/2026, áp dụng khả dụng từ 26/03/2026 00:00. Bốn mục tiêu mới 06–09/2026 được xác minh từ bản XLS 9/2026 đã lưu. [Bài công bố 2025](https://www.nso.gov.vn/du-lieu-va-so-lieu-thong-ke/2025/03/so-lieu-xuat-nhap-khau-cac-thang-nam-2025/)

| Kỳ hạn | Có đầu vào | Có bản thực tế | Đủ để chấm | MAE tấn | MAE nghìn USD |
|---|---:|---:|---:|---:|---:|
| +1 | 13 / 32 | 29 / 32 | 13 / 32 | 33.716,00 | 192.966,30 |
| +3 | 9 / 30 | 27 / 30 | 9 / 30 | 33.576,89 | 137.295,03 |

MAE chỉ tính trên các mốc giao nhau, dùng số lượng và kim ngạch gốc trong XLS cho cả đầu vào và giá trị chấm. Đây là kiểm tra hồi cứu Seasonal Naive trên phần có bằng chứng, chưa phải nghiệm thu toàn bộ ML3. Kết quả holdout cũ vẫn giữ nguyên.

### Backtest point-in-time trên tập con

Đã cố định [22 mốc trước đó](ml3-scoring-cohort-v1.json). Danh sách ưu tiên truy đầu vào xếp các tháng 2023 trước vì một tháng có thể mở đồng thời hai kỳ hạn. [XLS 2023](evidence/V01-2023-8.xls) khớp toàn bộ 12 tháng sau làm tròn. Bài đăng ghi 26/02/2024, nên quy ước khả dụng từ 27/02/2024 00:00 giờ Việt Nam. Các dự báo phát hành sớm hơn mốc đó tiếp tục thiếu bản tham chiếu khả dụng. [Bài công bố 2023](https://www.nso.gov.vn/du-lieu-va-so-lieu-thong-ke/2023/03/so-lieu-xuat-nhap-khau-cac-thang-nam-2023/)

| Kỳ hạn | Nhóm | Số mốc | MAE tấn | MAE nghìn USD |
|---|---|---:|---:|---:|
| +1 | Đã chấm trước | 13 | 33.716,00 | 192.966,30 |
| +1 | Mở thêm | 9 | 35.180,11 | 91.561,47 |
| +3 | Đã chấm trước | 9 | 33.576,89 | 137.295,03 |
| +3 | Mở thêm | 7 | 33.510,14 | 86.359,97 |

Độ phủ mới là **22/32** (+1) và **16/30** (+3). Sai số tuyệt đối ở từng mốc cũ đều giữ nguyên. Nhóm mới có sai số kim ngạch thấp hơn; vì thành phần thời gian khác nhau, kết quả không dùng để kết luận mô hình cải thiện. Các tháng tham chiếu tiếp theo có thể mở hai mốc mỗi tháng là 01–04/2024 và 01–04/2025 nếu tìm được bản công bố sớm hơn phiên bản tổng hợp đã có.

[Danh sách từng mốc thiếu](ml3-missing-origins.csv) xác nhận +1 còn **10 mốc** gồm 7 thiếu đầu vào và 3 thiếu cả hai, còn +3 thiếu **14 mốc** gồm 11 thiếu đầu vào và 3 thiếu cả hai. Không có mốc chỉ thiếu bản thực tế. [Thứ tự ưu tiên tài liệu](ml3-research-priority.csv) xếp bản phát hành sớm cho các tháng **01–04/2024 và 04/2025** đầu tiên. Mỗi tháng có thể mở trực tiếp hai mốc nếu bản tìm được đáp ứng hạn của từng mốc. Với tham chiếu 01–03/2025, cần thêm bản thực tế tương ứng 01–03/2026 để chấm. [Danh sách mốc và sai số đã chấm](ml3-scoring-cohort-v2.json) đóng băng 38 cặp kỳ hạn/mốc để so với lần mở rộng tiếp theo. Hai nhóm MAE đã báo cáo phía trên giữ nguyên.

Lệnh chỉ đọc danh mục, XLS và kết quả dự báo, rồi in báo cáo JSON:

```powershell
python -m src.ml.audit.check_export_availability --catalog docs/ml/customs-release-evidence.csv --predictions output/ml/additional_sensitivity/predictions.csv
```

## Trạng thái từng bài toán

| Bài toán | Phần đã kiểm chứng | Điều kiện còn thiếu |
|---|---|---|
| ML1 giá +1/+7 | Thí nghiệm lịch sử và luồng phát hành baseline trên dữ liệu thật | Đủ báo giá tiếp theo để chấm và đánh giá MAE trên tập mới |
| ML2 hướng giá và giảm mạnh | Thử nghiệm theo thời gian, validation chọn tần suất lịch sử ở cả bốn tỉnh cho hai mục tiêu | Đánh giá trên tập mới có lịch khả dụng và đủ sự kiện giảm mạnh |
| ML3 xuất khẩu | Thử nghiệm theo thời gian. Hai kỳ đã truy được đến bản sơ bộ chín tháng Cục Thống kê đăng ngày 22/10/2026 | Xác minh các bản thực sự khả dụng tại từng kỳ dự báo. Không gán ngày đăng tháng 10 cho các lần phát hành sớm hơn |
| ML4 biến động | Thử nghiệm theo thời gian, Ridge ở bốn tỉnh có MAE holdout cao hơn baseline lịch sử | Đánh giá trên tập mới có lịch khả dụng theo từng báo giá |

Bảng kết quả holdout trước đó được giữ nguyên. [Báo cáo ML2–ML4](additional-sensitivity.md)

Xem [ma trận Gate 1–6 và lệnh tái lập](implementation-gates.md).
