# Thu phiên bản ngoại sinh và giao thức ML1 tiến cứu

## Nguồn đã kết nối

Hai luồng hiện có của futures và FX đọc CSV lịch sử qua Bronze và Gold. Chúng không lưu thời điểm phát hành từng phiên bản. Dùng lại nguồn bài ngày Giacaphe, vốn đã có trong raw JSONL của repo. FX mới đọc XML công khai của Vietcombank, mỗi lượt cách nhau tối thiểu năm phút. Nguồn này là tỷ giá ngân hàng bán USD, khác chuỗi DAILY/CLOSE dùng trong sensitivity.

| Nguồn | Báo giá đã thu | Ngày ghi trên nguồn | Lần đầu nhận UTC | Giờ Việt Nam |
|---|---:|---|---|---|
| Giacaphe Robusta London, giá khớp từng hợp đồng | 5 | 23/11/2026 | 23/11 16:18:28.916864 | 23/11 23:18:28 |
| Vietcombank USD/VND SELL | 1 | 23/11/2026 | 23/11 16:18:29.397503 | 23/11 23:18:29 |

Giacaphe ghi ngày cập nhật của bài và kỳ hạn từng hợp đồng. Giá này chưa được xác nhận là close của phiên London hoặc chuỗi continuous tương thích với mô hình hồi cứu. Vietcombank ghi giờ trên feed nhưng XML không gắn timezone. Sổ giữ nguyên trường nguồn và đánh dấu timezone nguồn là giả định. Cả hai có bằng chứng thời điểm hệ thống nhận, còn `published_at_utc` để NULL. [Bài Giacaphe ngày 23/11](https://giacaphe.com/gia-ca-phe-noi-dia-ngay-2026-11-23/) · [Trang tỷ giá Vietcombank](https://www.vietcombank.com.vn/vi-VN/KHCN/Cong-cu-Tien-ich/Ty-gia)

SQLite nghiên cứu lưu nội dung HTTP theo SHA-256, URL, khóa nguồn/chuỗi/ngày/giá/đơn vị, hash phiên bản và các lần giá thay đổi. Đọc as-of theo UTC. Truy vấn hiển thị thêm giờ Việt Nam. Nếu nguồn quay lại một giá cũ, ghi sự kiện mới nhưng giữ `first_seen_at_utc` của phiên bản gốc. Lượt thu lặp cùng giá không thêm phiên bản hoặc sự kiện trùng.

Kiểm tra trên dữ liệu thật xác nhận không có giá trước giờ nhận và chọn đúng giá tại giờ nhận cho cả sáu phiên bản. Dữ liệu mẫu xác nhận giá đến sau cutoff bị loại, bản chỉnh sửa sau phát hành không thay dự báo cũ, nguồn thiếu trả NULL, và giá quay về phiên bản cũ vẫn chọn đúng sau mốc quay lại. Kết quả MAE/RMSE thử được tính trên cùng dòng đã có đủ hai dự báo và giá thực tế.

## Giao thức 60 kỳ

Manifest `ml1-prospective-protocol.json` hiện là `BLOCKED_SOURCE_AND_MODEL_FREEZE`. Ghi trước ngày bắt đầu vào manifest đã đóng băng, chọn thứ Hai đầu tiên sau ngày hoàn tất xác minh nguồn và đóng băng mô hình. Không điền ngày lùi hoặc đếm các báo giá thử hiện tại.

- **Bắt đầu.** Xác minh ngày phiên và định nghĩa giá London, chốt hợp đồng hoặc quy tắc chuyển kỳ hữu hạn có dữ liệu train cùng định nghĩa, kiểm tra toàn bộ chuỗi theo UTC. FX tiếp tục được thu để đánh giá nguồn. Ứng viên v1 chỉ thêm futures.
- **Mô hình.** Naive lấy giá BBW gần nhất. Ridge + futures kỳ +7 dùng giá hiện tại, lag 1/7, MA/SD lịch sử 7 kỳ và giá futures hợp lệ. Fit StandardScaler và Ridge alpha 10 theo từng tỉnh trên ít nhất 60 mẫu huấn luyện đủ bằng chứng mỗi tỉnh. Nhãn phải khả dụng trước mốc fit. Ghi hash artifact, input và thời điểm freeze trước khi ghi nhận mốc đầu. Không fit lại trong giai đoạn đánh giá.
- **Lịch.** Giữ lịch BBW hiện tại với cửa sổ 21:45–23:00 giờ Việt Nam. Dùng giờ phát hành thực tế của Naive trong cửa sổ làm forecast origin. Bản shadow phải lưu trong 15 phút từ origin và chỉ dùng giá đã có tại origin. Đếm 60 ngày báo giá BBW hợp lệ đầu tiên mỗi tỉnh, kể cả khi không phát hành kịp hoặc thiếu ngoại sinh. Chốt từng ngày lúc 00:00 ngày D+3 giờ Việt Nam để thu bù trong cửa sổ hiện tại. Báo giá lần đầu xuất hiện sau mốc chốt không chèn ngược vào danh sách kỳ đã chốt.
- **Dữ liệu trễ.** Không phát hành bù. Futures quá bảy ngày hoặc thiếu thì để trạng thái thiếu. Giá sửa sau origin chỉ có thể dùng ở kỳ sau. Chấm theo báo giá BBW đầu tiên hệ thống thu được của kỳ quan sát thứ bảy tiếp theo cùng chuỗi, theo sổ Naive hiện có.
- **Báo cáo.** Tỷ lệ có dự báo bằng số đã phát hành chia số mốc đã quan sát, tối đa 60 mốc mỗi tỉnh. Nếu đã phát hành ứng viên nhưng chưa đủ bảy quan sát, trạng thái chờ. MAE/RMSE của cả hai mô hình dùng cùng tập đã chấm, hiển thị ngày nhãn và số mốc còn chờ. Tệp shadow cần `province, observation_date, recorded_at_utc, model_sha256, futures_version, predicted_vnd_kg`. Chưa có artifact Ridge đóng băng hay tệp phát hành shadow thực tế.

## Lệnh chạy

```powershell
python -m src.ml.exogenous_capture --db output/ml/prospective/exogenous.sqlite collect
python -m src.ml.exogenous_capture --db output/ml/prospective/exogenous.sqlite as-of --source giacaphe --series ICE_RC_2027-01_LAST --origin 2026-11-23T23:19:00+07:00
python -m src.ml.baselines.ml1_prospective_report --protocol docs/ml/ml1-prospective-protocol.json --ledger output/ml/bbw_forward_price.sqlite --quotes output/ml/bbw_quote_versions.csv --exogenous output/ml/prospective/exogenous.sqlite
```

Collector mới chạy theo lệnh riêng, chưa gắn lịch vào job Naive. Đường dẫn `output/ml/prospective` tách dữ liệu thử khỏi Gold, Dashboard và sổ phát hành BBW.

Xem [nghiệm thu tương thích futures](ml1-futures-compatibility.md) trước khi kích hoạt.
