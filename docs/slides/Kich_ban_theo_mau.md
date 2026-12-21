# Kịch bản thuyết trình (30 slide, hai người)

Lời nói khớp với `Slide_Robusta_theo_mau.pptx`. Thay [tên người 1] và [tên người 2] bằng tên thật.

| | Người 1 | Người 2 |
|---|---|---|
| Slide | 1–15 | 16–30 |
| Nội dung | Bối cảnh, vấn đề, mục tiêu, thách thức, giải pháp | Mô hình dự báo, kết quả, dashboard, demo, kết luận |
| Độ dài | khoảng 1.040 tiếng | khoảng 840 tiếng, thêm demo |

# NGƯỜI 1: Hệ thống dữ liệu (slide 1–15)

## Slide 1. Trang bìa

Kính chào thầy và các bạn. Nhóm em xin trình bày đề tài xây dựng nền tảng Data Lakehouse phục vụ phân tích thị trường và dự báo giá cà phê Robusta Việt Nam. Hệ thống gom dữ liệu từ mười luồng nguồn, làm sạch, rồi dự báo giá mỗi ngày. Em là [tên người 1], trình bày phần hệ thống dữ liệu. Bạn [tên người 2] sẽ trình bày phần dự báo và kết quả.

## Slide 2. TỔNG QUAN NỘI DUNG BÁO CÁO

Bài báo cáo có chín phần, đi theo mô hình SQCA thầy gợi ý: bối cảnh ở phần 1, vấn đề và câu hỏi ở phần 2, từ phần 3 là cách nhóm trả lời các câu hỏi đó.

## Slide 3. 1. BỐI CẢNH & THỰC TRẠNG – Cà phê là mặt hàng tỷ đô, nhưng giá biến động rất mạnh

Năm 2025 Việt Nam xuất khẩu 1,59 triệu tấn cà phê, đạt 8,9 tỷ USD. Nhưng giá biến động rất mạnh. Đầu năm 2020 giá Đắk Lắk khoảng 32.000 đồng một kg, lên đỉnh 135.400 vào tháng 3 năm 2025, và giữa tháng 12 năm 2026 còn khoảng 70.000. Đường cam là giá London đã quy đổi, đi rất sát giá trong nước. Người trồng, cơ sở thu mua và doanh nghiệp đều cần theo dõi giá này.

## Slide 4. 1. BỐI CẢNH & THỰC TRẠNG – Dữ liệu về thị trường cà phê đang nằm rải rác ở nhiều nơi

Dữ liệu có hai nhóm. Nhóm đổi hằng ngày là giá nội địa, giá London, tỷ giá, thời tiết và nhiên liệu. Nhóm công bố theo kỳ là xuất khẩu, sản lượng, cung cầu và tồn kho. Các hình bên dưới là trang nguồn thật mà nhóm đã khảo sát. Mỗi nơi một định dạng, một đơn vị và một nhịp cập nhật.

## Slide 5. 2. VẤN ĐỀ NGHIÊN CỨU – Từ ba khó khăn đến ba câu hỏi nghiên cứu

Từ thực trạng đó, người theo dõi thị trường gặp ba khó khăn. Một là tốn công tổng hợp và khó kiểm tra lại, vì mỗi nguồn một đơn vị, một nhịp cập nhật. Hai là khó dự báo ngắn hạn, vì giá đổi từng ngày. Ba là số liệu phải kịp lúc và dễ xem. Từ mỗi khó khăn nhóm đặt ra một câu hỏi. Phần kết luận sẽ trả lời lại từng câu.

## Slide 6. 3. MỤC TIÊU VÀ PHƯƠNG PHÁP NGHIÊN CỨU

Mục tiêu là xây dựng nền tảng Data Lakehouse tích hợp dữ liệu cà phê Robusta, phục vụ phân tích, dự báo và trình bày trên dashboard. Nhóm dùng sáu phương pháp, từ nghiên cứu lý thuyết, thu thập, thiết kế, đến triển khai thực nghiệm và đánh giá.

## Slide 7. 4. THÁCH THỨC & HẠN CHẾ – Khó ở khâu ghép dữ liệu và khâu dự báo giá

Có hai nhóm thách thức. Về dữ liệu, các nguồn khác nhịp, khác đơn vị và khác định dạng: London tính USD trên tấn, trong nước tính đồng trên kg. Về dự báo, giá là chuỗi không dừng, giữ nguyên giá hôm nay là mốc đơn giản nhưng khó vượt, và chỉ được dùng thông tin đã biết lúc dự báo. Hai biểu đồ cho thấy đa số ngày giá đổi rất ít, nhưng có thời kỳ biến động tăng vọt.

## Slide 8. 4. THÁCH THỨC & HẠN CHẾ – Hạn chế của cách lưu trữ truyền thống

Data Warehouse truyền thống quản lý bảng tốt nhưng kém linh hoạt với tệp gốc nhiều định dạng. Data Lake lưu được mọi loại tệp với chi phí thấp nhưng thiếu quản lý giao dịch và phiên bản. Bài toán của nhóm cần cả hai, nên nhóm chọn Lakehouse.

## Slide 9. 5. GIẢI PHÁP – Kiến trúc hệ thống

Đây là kiến trúc tổng thể. Python thu thập dữ liệu từ API và tệp. MinIO lưu tệp, Iceberg tổ chức thành bảng, Nessie quản lý phiên bản, Spark xử lý và kiểm tra. Dữ liệu đi qua ba tầng Bronze, Silver, Gold rồi ra dashboard Streamlit. Airflow điều phối, chạy trên Docker trong một máy.

## Slide 10. 5. GIẢI PHÁP – Thu thập và xử lý: mười luồng nguồn, hai cách chạy

Hệ thống có mười luồng nguồn, chia hai nhóm, đều xử lý theo lô. Năm luồng hằng ngày chạy lúc 7 giờ sáng: giá nội địa và giá nhiên liệu từ Bloomberg Businessweek, giá London từ Giacaphe, tỷ giá từ Google Finance, thời tiết từ Open-Meteo. Năm luồng theo tệp dùng cho số liệu công bố theo tháng hoặc năm. Tệp gốc được lưu nguyên kèm mã băm, rồi tất cả đi qua ba tầng Bronze, Silver, Gold.

## Slide 11. 5. GIẢI PHÁP – Kiến trúc ba tầng lưu trữ của Lakehouse

Dữ liệu đi qua ba tầng. Bronze giữ nguyên bản gốc, 16 bảng. Silver chuẩn hóa đơn vị, ngày, tỉnh và loại dòng trùng, 15 bảng. Gold tổ chức thành Fact, Dimension và Data Mart, 32 bảng. Tổng cộng 63 bảng, khoảng 0,95 triệu dòng tại ngày 20 tháng 12. Các bảng dùng định dạng Iceberg trên MinIO, mỗi lần ghi tạo một snapshot nên xem lại được bản cũ. Nessie quản lý danh mục và phiên bản.

## Slide 12. 5. GIẢI PHÁP – Tầng Gold: 13 Dimension, 14 Fact và 5 Data Mart

Tầng Gold có 13 Dimension, 14 Fact và 5 Data Mart. Bảng này cho thấy mỗi Fact nối với những Dimension nào, dấu chấm nghĩa là có nối. Mọi Fact đều nối với dim_source nên luôn biết số liệu đến từ đâu. Các Fact dùng chung ngày, năm, địa lý nên ghép được với nhau. Ví dụ, Fact giá nội địa ghép với thời tiết thành một Data Mart cho dashboard.

## Slide 13. 5. GIẢI PHÁP – Luồng ETL và sơ đồ DFD: ví dụ giá nội địa

Mỗi nguồn có một sơ đồ DFD riêng trong báo cáo. Cộng thêm luồng Data Mart và luồng dự báo là 12 sơ đồ. Ví dụ luồng giá nội địa có chín bước. Ba bước đầu lấy dữ liệu và ghi tệp gốc. Ba bước giữa tách bản ghi, chuẩn hóa và chọn một giá mỗi ngày. Ba bước cuối bổ sung chuỗi giá, tra khóa Dimension, kiểm tra rồi ghi vào Fact.

## Slide 14. 5. GIẢI PHÁP – Sơ đồ DFD luồng dự báo giá hằng ngày

Sau khi dữ liệu vào Gold, luồng dự báo chạy sáu bước. Hai bước đầu ghép giá nội địa với giá London và tỷ giá của ngày gần nhất trước đó, gặp số từ tương lai thì dừng. Hai bước tiếp theo so năm mô hình và ước lượng khoảng giá. Hai bước cuối chấm điểm dự báo cũ trước, rồi mới ghi dự báo mới vào sổ.

## Slide 15. 5. GIẢI PHÁP – Tự động hóa bằng Airflow, có cổng kiểm tra ở từng tầng

Airflow chạy 51 tác vụ lúc 7 giờ sáng mỗi ngày, chia thành chín nhóm nối tiếp. Giữa các tầng có cổng kiểm tra. Nếu dữ liệu không đạt, tác vụ dừng, các bước sau không chạy, dashboard vẫn giữ số của lần chạy trước. Năm lần chạy theo lịch từ 14 đến 18 tháng 12 đều thành công. Phần em vừa trình bày là cách hệ thống gom, xử lý và tự cập nhật dữ liệu mỗi ngày. Tiếp theo, bạn [tên người 2] sẽ trình bày cách nhóm dùng dữ liệu này để dự báo giá và kết quả đạt được.

# NGƯỜI 2: Dự báo và kết quả (slide 16–30)

## Slide 16. 6. THỰC NGHIỆM MÔ HÌNH DỰ BÁO GIÁ – Dữ liệu và ý tưởng: giá London đổi trước, nội địa theo sau

Cảm ơn bạn. Từ kho dữ liệu đó, nhóm em xây dựng và so sánh năm mô hình dự báo giá. Dữ liệu dự báo có 6.054 dòng, bốn tỉnh Tây Nguyên, từ 2020 đến 2026. Biểu đồ cho thấy biến động London hôm nay đi cùng chiều với biến động giá nội địa phiên sau, tương quan 0,64. Nhóm cũng kiểm định tính dừng bằng ADF: mức giá không dừng, phần trăm thay đổi thì dừng. Vì vậy mô hình dự báo phần trăm thay đổi, rồi đổi ngược ra giá, cho hai kỳ hạn là phiên kế tiếp và sau 7 phiên.

## Slide 17. 6. THỰC NGHIỆM MÔ HÌNH DỰ BÁO GIÁ – Chọn biến đầu vào bằng AIC và BIC

AIC và BIC dùng để xem thêm một biến có đáng không. Bảng này ghi mức thay đổi BIC: số âm nghĩa là đáng thêm. Hai biến liên quan tới London giảm BIC. Tỷ giá thêm riêng, lượng mưa, nhiệt độ và giá xăng dầu đều làm BIC tăng, nên không đưa thêm vào mô hình.

## Slide 18. 6. THỰC NGHIỆM MÔ HÌNH DỰ BÁO GIÁ – Năm mô hình và cách kiểm tra cuốn chiếu

Nhóm so năm mô hình. Naive giữ nguyên giá hôm nay, làm mốc. ARIMA chỉ dùng chuỗi giá nội địa. Ridge-ECM và XGBoost dùng chung mười đặc trưng: bốn về giá nội địa, bốn về London, một về độ lệch giữa hai giá và một về mức biến động. LSTM đọc ba chuỗi trong 20 phiên. Đầu mỗi năm, mô hình học lại từ dữ liệu trước đó. Ba năm 2023 đến 2025 để chọn, năm 2026 để kiểm tra độc lập.

## Slide 19. 6. THỰC NGHIỆM MÔ HÌNH DỰ BÁO GIÁ – Huấn luyện và dự báo bằng mô hình Ridge-ECM

Ridge-ECM là hồi quy tuyến tính có phạt, thêm thành phần hiệu chỉnh độ lệch giữa giá nội địa và London. Mười đặc trưng được chuẩn hóa, đưa vào hồi quy với hệ số phạt bằng 10, ra phần trăm thay đổi rồi đổi thành giá. Biểu đồ bên phải là hệ số của từng đặc trưng. Biến động London phiên gần nhất ảnh hưởng lớn nhất, đúng với ý tưởng ban đầu.

## Slide 20. 6. THỰC NGHIỆM MÔ HÌNH DỰ BÁO GIÁ – Kết quả phiên kế tiếp (+1): Ridge-ECM sai số thấp nhất

Đây là sai số trung bình, càng thấp càng tốt. Năm 2026, Ridge-ECM sai 462,4 đồng một kg, Naive sai 739,6, tức là giảm 37,5%, p nhỏ hơn 0,001. ARIMA trùng Naive. Bảng bên phải cho thấy ba mô hình dùng tín hiệu London đều tốt hơn Naive ở cả bốn năm, nên kết quả không phải do may mắn ở một năm. Năm 2024 LSTM nhỉnh hơn một chút, nhưng tính chung Ridge-ECM thấp nhất.

## Slide 21. 6. THỰC NGHIỆM MÔ HÌNH DỰ BÁO GIÁ – Giá thực và giá dự báo năm 2026 tại Đắk Lắk

Biểu đồ đặt giá thực cạnh giá dự báo của Naive và Ridge-ECM. Naive luôn chậm một phiên vì nó lấy giá hôm nay. Ridge-ECM bám sát hơn khi giá đổi mạnh: với những phiên giá đổi trên 1.500 đồng, sai số giảm từ 2.449 xuống 1.083. Ngược lại, khi giá đứng yên thì Naive đúng tuyệt đối, còn mô hình sai khoảng 233 đồng.

## Slide 22. 6. THỰC NGHIỆM MÔ HÌNH DỰ BÁO GIÁ – Kết quả sau 7 phiên (+7): chưa mô hình nào tốt hơn rõ rệt

Ở kỳ hạn bảy phiên, XGBoost sai số thấp nhất năm 2026 nhưng chỉ giảm 3,8% so với Naive, p bằng 0,087, chưa đủ bằng chứng. Theo quy tắc đã đặt, nhóm giữ Naive.

## Slide 23. 7. KẾT QUẢ TRIỂN KHAI HỆ THỐNG – Kho dữ liệu: 63 bảng, khoảng 0,95 triệu dòng

Đây là kết quả của phần dữ liệu. Kho hiện có 63 bảng, khoảng 0,95 triệu dòng. Ảnh bên dưới là các thành phần đang chạy trong Docker. Mỗi lần chạy hết quy trình mất từ 51 đến 75 phút, đo lúc quy trình còn 62 tác vụ.

## Slide 24. 7. KẾT QUẢ TRIỂN KHAI HỆ THỐNG – Dashboard: dự báo giá và khoảng giá

Dashboard có 12 trang, chia bốn nhóm. Bên trái là trang dự báo: chọn tỉnh, xem giá gần nhất, dự báo phiên kế tiếp và sau 7 phiên. Bên phải là trang khoảng giá, vùng tô màu là khoảng dự báo 80%. Người không biết kỹ thuật vẫn dùng được.

## Slide 25. 7. KẾT QUẢ TRIỂN KHAI HỆ THỐNG – Dashboard: so sánh London và xuất khẩu

Hai trang khác của dashboard. Bên trái so sánh giá nội địa với giá London quy đổi và tỷ giá. Bên phải là xuất khẩu cà phê theo tháng. Ngoài ra còn các trang xu hướng giá, thời tiết và cung cầu thế giới. Giá và tỷ giá tự cập nhật mỗi sáng, còn số xuất khẩu có khi cơ quan thống kê công bố.

## Slide 26. 8. DEMO HỆ THỐNG

Sau đây nhóm em xin demo. Thứ tự: mở Airflow xem lần chạy gần nhất, mở MinIO xem tệp gốc, rồi mở dashboard chọn Đắk Lắk và xem dự báo.

> Không đọc: người 1 thao tác máy, người 2 nói. Mở sẵn ba trang trước giờ báo cáo. Nếu mạng hoặc máy trục trặc, quay lại ảnh ở slide 24 và 25 để nói tiếp.

## Slide 27. 9. KẾT LUẬN – Kết quả đạt được: trả lời ba câu hỏi nghiên cứu

Nhóm trả lời lại ba câu hỏi. Một, đã gom được mười luồng nguồn vào ba tầng và truy được về gốc. Hai, dự báo phiên kế tiếp có sai số thấp hơn Naive 37,5% trên năm 2026, còn bảy phiên thì chưa. Ba, hệ thống tự chạy lúc 7 giờ mỗi sáng và người dùng xem trên dashboard.

## Slide 28. 9. KẾT LUẬN

Về hạn chế: hệ thống chạy trên một máy, khoảng giá bốn tuần còn hẹp khi giá biến động mạnh, kết quả dự báo thật mới có vài ngày, và hệ thống phụ thuộc cấu trúc trang nguồn. Hướng phát triển là triển khai trên nhiều máy, hiệu chỉnh khoảng giá, theo dõi sai số tự động và thêm nguồn London dự phòng.

## Slide 29. TÀI LIỆU THAM KHẢO

Đây là các tài liệu chính. Danh mục đầy đủ có 66 tài liệu trong báo cáo.

## Slide 30. CẢM ƠN THẦY VÀ CÁC BẠN ĐÃ LẮNG NGHE

Nhóm em xin cảm ơn thầy và các bạn. Nhóm sẵn sàng trả lời câu hỏi.
