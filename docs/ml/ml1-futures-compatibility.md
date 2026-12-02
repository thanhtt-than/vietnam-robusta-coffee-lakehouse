# Nghiệm thu tương thích London futures cho ML1 kỳ +7

**Kết luận ngày 23/11/2026: BLOCKED.** Chưa đủ bằng chứng để fit mô hình tiến cứu, chưa đóng băng artifact hoặc đặt ngày bắt đầu. Cả bốn tỉnh vẫn 0/60. Naive tiếp tục phát hành.

| Trường | Chuỗi huấn luyện đã chạy sensitivity | Nguồn Giacaphe đang thu |
|---|---|---|
| Nguồn và sàn | Gold `fact_futures_price`, `source_key=1013198516018842028`, nguồn `historical_csv` của London futures | Bài giá cà phê theo ngày, mục Robusta London, công bố giá từng hợp đồng |
| Loại giá | `Lần cuối` được ánh xạ vào `last_price`. Chuỗi không gắn cờ closing, settlement hoặc phiên bản phát hành. Không xác minh được đơn vị cung cấp CSV ban đầu | `Giá khớp`. Bảng còn có `Hôm trước`, mở cửa, cao/thấp, khối lượng và số hợp đồng mở. Không gắn nhãn settlement |
| Đơn vị | USD/tấn theo cách sử dụng trong DM15 và quy cách ICE | USD/tấn theo bảng giá nguồn |
| Ngày | `Ngày` chuyển thành `trade_date`, rồi Gold lưu `trade_date_key`. Không có timestamp phiên hoặc giờ công bố trong schema đã truy | `Cập nhật` trên bài là ngày báo cáo. Thời điểm nhận UTC được lưu riêng. Không suy ra ngày phiên từ giờ nhận |
| Hợp đồng | Silver chọn một giá mỗi `trade_date` theo ưu tiên nguồn, object và vị trí. Không có contract ID hoặc lịch roll trong schema Silver/Gold | Có mã kỳ hạn MM/YY cho từng dòng. Collector giữ từng chuỗi riêng, chưa áp dụng roll |

Truy vết sử dụng code chuẩn hóa Bronze/Silver, Gold export đã kiểm chứng và metadata S3 đã lưu. Lượt đọc lại byte CSV gốc lúc này trả `SlowDownRead` từ MinIO. Do đó các trường có mặt trong file gốc ngoài trường đã dùng ở code chưa được xác minh thêm. [Quy cách hợp đồng ICE Robusta](https://www.ice.com/products/37089079/Robusta-Coffee-Futures) · [Bài Giacaphe ngày 23/11](https://giacaphe.com/gia-ca-phe-noi-dia-ngay-2026-11-23/)

## Đối chiếu và kiểm thử

- Kho Giacaphe có 22 bài ngày 14/08–05/09/2026. Đối chiếu cùng ngày với chuỗi huấn luyện có 15 giao điểm và 0 giá khớp. Dịch về một ngày lịch khớp 16/16 giao điểm. Nếu lấy ngày giao dịch có trong chuỗi huấn luyện ngay trước ngày bài, **20/22 bài khớp**, đều là **hợp đồng 11/2026**. Hai bài còn lại không có giá khớp hợp lệ để dùng. Đây là bằng chứng hỗ trợ cách gán phiên trước và hợp đồng trong đoạn này; chưa chứng minh quy tắc roll xuyên lịch sử hoặc giá settlement.
- Năm quote thật ngày bài 23/11 được nhận lúc 23:18:28 giờ Việt Nam. Nếu 23/11 là phiên London, mốc đóng cửa chuẩn 17:30 London rơi vào 00:30 ngày 24/11 giờ Việt Nam. Thời điểm nhận trước mốc đó chưa cho biết quote đang mô tả phiên nào. Truy vấn đọc đúng từng contract tại timestamp nhận và không thấy cùng phiên bản trước timestamp. [Giờ giao dịch ICE](https://www.ice.com/products/37089079/Robusta-Coffee-Futures)
- Kiểm thử bằng SQLite tạm xác nhận phiên bản đến sau 00:00 Việt Nam không đổi ngày mà nguồn đã khai báo, giá nhận sau origin bị loại, contract đến sau lúc đổi kỳ không bị thay bằng contract khác và báo giá quá hạn trả rỗng. Chưa có kiểm thử feature đầu-cuối bằng chuỗi **đã đạt chuẩn**. Công cụ báo cáo từ chối dùng quote thiếu cờ `VERIFIED_SESSION_SETTLEMENT` hoặc sai đơn vị cho ứng viên.
- Lượt thu lại Vietcombank USD/VND SELL lúc 23:24:22 giờ Việt Nam giữ nguyên giá 25.990 và mốc nhận ban đầu, không thêm phiên bản hay sự kiện trùng. Sổ Naive vẫn có 16 dự báo, 4 đã chấm, 12 đang chờ. MAE +1 đợt đầu giữ 0 đ/kg; +7 chưa có điểm chấm.

## Phương án dùng dữ liệu đồng nhất

Ưu tiên một nguồn **settlement theo hợp đồng RC** cho cả lịch sử và vận hành. ICE Report Center có báo cáo cuối ngày và các gói CSV theo thuê bao; chưa có quyền truy cập hoặc tệp mẫu đủ thông tin trong phiên này. Trước khi chọn, đối chiếu ngày phiên, contract, đơn vị, giá settlement và thời điểm phiên bản được nhận hoặc công bố. [ICE Report Center](https://www.ice.com/report-center)

Nếu xây lại chuỗi, đề xuất quy tắc cho cả train và live là giữ hợp đồng đang chọn đến trước ngày thông báo đầu tiên một số phiên ICE cố định, rồi chuyển sang kỳ hạn niêm yết kế tiếp. Số phiên và lịch phải đóng băng trước khi fit; báo cáo sẽ lưu cả mã cũ và mới, giữ giá nguyên gốc và đánh dấu ngày roll. Chỉ dùng các quan sát có settlement đã biết tại origin. Có thể đánh giá Giacaphe riêng bằng định nghĩa “giá khớp ở một thời điểm thu cố định” khi có đủ lịch sử timestamp thực, ngày phiên và mẫu đổi kỳ. Không nối trực tiếp lịch sử settlement với giá khớp trong phiên.

```powershell
python -m src.ml.audit.check_futures_compatibility --historical output/ml/exogenous/futures.json --giacaphe-archive raw_data/giacaphe_futures/robusta_arabica_history.jsonl --capture-db output/ml/prospective/exogenous.sqlite
python -m src.ml.exogenous_capture --db output/ml/prospective/exogenous.sqlite collect --source fx
python -m src.ml.baselines.ml1_prospective_report --protocol docs/ml/ml1-prospective-protocol.json --ledger output/ml/bbw_forward_price.sqlite --quotes output/ml/bbw_quote_versions.csv --exogenous output/ml/prospective/exogenous.sqlite
```
