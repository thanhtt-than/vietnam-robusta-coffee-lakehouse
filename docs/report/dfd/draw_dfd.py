"""DFD của từng luồng ETL: một bản mô tả, hai bản xuất (PNG cho báo cáo, .drawio để chỉnh sửa).

Chạy: python docs/report/dfd/draw_dfd.py
"""
import textwrap
from pathlib import Path
from xml.sax.saxutils import quoteattr

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, Rectangle

OUT = Path(__file__).parent
HEIGHT = {"11_data_mart": 12.3}  # cm; các hình khác cao 15
COLW, COLX = (3.65, 4.75, 3.65), (0, 5.7, 12.5)  # cm: ba cột kho - tiến trình - kho
WIDTH, FILL, CODE = 16.15, .66, .82  # FILL: phần chiều cao hàng dành cho ô; CODE: ngăn mã
COLORS = {"E": ("#E3F1E1", "#4F8F4A"), "P": ("#DCE8F7", "#3D6FA8"), "R": ("#FFFFFF", "#3D6FA8"),
          "raw": ("#EFEFEF", "#6B6B6B"), "bronze": ("#F6E3D0", "#A5642A"), "silver": ("#E8ECF1", "#6C7A89"),
          "gold": ("#FBF0C9", "#A8851A"), "log": ("#F4EDF7", "#7D5A93")}


# Nút: (loại, cột 0-1-2, hàng đầu, hàng cuối, mã, tên). Tiến trình ở cột giữa, theo đúng thứ tự số.
# Hàng nguyên = trọn ô; hàng lẻ = cắt ngang giữa hàng để hai kho cùng nối vào một tiến trình.
# Cạnh: (từ, đến, nhãn, độ lệch dọc so với tâm tiến trình (cm) hoặc "skip"/"lane").


def api_flow(k, ext, top, raw, log, bronze, p4, p5, p6, silver, dim, dims, lookup, merge, fact, use, lab, plan=False):
    """Luồng nguồn động: API -> MinIO -> Bronze -> Silver -> Gold."""
    order = ["plan", "get", "put"] if plan else ["get", "put", "plan"]
    names = dict(get=top[0], put=top[1], plan=top[2], load=p4, norm=p5, pick=p6, dim=dim, look=lookup, merge=merge)
    order += ["load", "norm", "pick"] + (["dim"] if dim else []) + ["look", "merge"]
    r = {key: i for i, key in enumerate(order)}
    nodes = {key: ("P", 1, i, i, f"{k}.{i + 1}", names[key]) for key, i in r.items()}
    end = len(order)
    nodes |= {"E": ("E", 0, r["get"], r["get"], f"E{k}", ext),
              "raw": ("raw", 2, min(r["plan"], r["put"]), 3, f"D{k}.1", raw),
              "log": ("log", 0, r["plan"], r["plan"], f"D{k}.2", log), "log2": ("log", 2, 4, 4, f"D{k}.2", log),
              "bronze": ("bronze", 0, 3, 4, f"D{k}.3", bronze), "silver": ("silver", 2, 5, r["look"], f"D{k}.4", silver),
              "dims": ("gold", 0, r["look"] - bool(dim), r["look"], f"D{k}.5", dims),
              "fact": ("gold", 2, r["merge"], end, f"D{k}.6", fact), "use": ("R", 1, end, end, "", use)}
    side = "wide" if plan else "narrow"  # chừa chỗ cho mũi tên vòng
    edges = [("E", "get", lab["resp"], -.18 if plan else 0), ("get", "E", lab["req"], .18 if plan else .3, side), ("get", "put", lab["ok"], 0),
             ("put", "raw", lab["put"], 0), ("raw", "plan", lab["ckpt"], 0), ("plan", "log", lab["run"], 0, side),
             ("plan", "get", lab["plan"], 0) if plan else ("get", "plan", lab["plan"], "skip"),
             ("raw", "load", lab["read"], 0), ("bronze", "load", lab["ids"], -.18), ("load", "bronze", lab["new"], .18)]
    return nodes, edges + tail(lab, dim) + [("norm", "log2", lab["rej"], 0), ("fact", "merge", lab["exist"], .18),
                                            ("merge", "fact", lab["merge"], -.18), ("fact", "use", lab["use"], 0)]


def tail(lab, dim):
    edges = [("bronze", "norm", lab["rawrec"], 0), ("norm", "pick", lab["valid"], 0), ("pick", "silver", lab["canon"], 0),
             ("silver", "look", lab["srow"], 0), ("dims", "look", lab["fk"], 0), ("look", "merge", lab["cand"], 0)]
    return edges + ([("silver", "dim", lab["dimin"], 0), ("dim", "dims", lab["dimout"], 0)] if dim else [])


def file_flow(k, ext, p, raw, log, bronze, silver, dim, dims, fact, use, lab, promote=None):
    """Luồng nạp theo tệp: tệp -> MinIO -> Bronze -> Silver -> Gold. p: tên tiến trình theo thứ tự."""
    order = ["get", "put", "load", "norm", "pick"] + (["dim"] if dim else []) + ["look", "merge"]
    names = p[:5] + ([dim] if dim else []) + p[5:]
    r = {key: i for i, key in enumerate(order)}
    nodes = {key: ("P", 1, i, i, f"{k}.{i + 1}", names[i]) for key, i in r.items()}
    end = len(order)
    nodes |= {"E": ("E", 0, 0, 0, f"E{k}", ext), "raw": ("raw", 2, 1, 2, f"D{k}.1", raw),
              "log": ("log", 0, 1.25, 1.96, f"D{k}.2", log), "log2": ("log", 2, 3, 3, f"D{k}.2", log),
              "bronze": ("bronze", 0, 2.04, 3, f"D{k}.3", bronze), "silver": ("silver", 2, 4, r["look"], f"D{k}.4", silver),
              "dims": ("gold", 0, r["look"] - bool(dim), r["look"], f"D{k}.5", dims),
              "fact": ("gold", 2, r["merge"], end, f"D{k}.6", fact)}
    edges = [("E", "get", lab["file"], 0), ("get", "put", lab["ok"], 0), ("put", "raw", lab["put"], 0),
             ("raw", "load", lab["read"], 0), ("load", "log", lab["stop"], -.22), ("load", "bronze", lab["new"], .22),
             ("norm", "log2", lab["rej"], 0), ("merge", "fact", lab["merge"], 0), ("fact", "use", lab["use"], 0)]
    if promote:
        nodes["use"] = ("P", 1, end, end, f"{k}.{end + 1}", promote[0])
        nodes["final"] = ("gold", 0, end, end, f"D{k}.7", promote[1])
        edges += [("use", "final", promote[2], 0)]
    else:
        nodes["use"] = ("R", 1, end, end, "", use)
    return nodes, edges + tail(lab, dim)


LOG = "Nhật ký lần chạy"
MART = "Luồng 11: Data Mart và dashboard"
FLOWS = {}


def end_at_fact(flow):
    """Luồng không có mart phía sau: bỏ ô đích, Fact là điểm cuối."""
    nodes, edges = flow
    kind, col, r0, _, code, text = nodes["fact"]
    return ({k: n for k, n in nodes.items() if k != "use"} | {"fact": (kind, col, r0, r0, code, text)},
            [e for e in edges if "use" not in e[:2]])

FLOWS["01_gia_noi_dia"] = ("Luồng 1. Giá cà phê nội địa", api_flow(
    1, "BBW: API commodity-spot-prices", ["Gọi API và kiểm tra phản hồi", "Ghi lô gốc", "Lập kế hoạch cửa sổ ngày"],
    "MinIO: coffee_prices/, domestic_price/", LOG, "coffee_prices_raw, domestic_prices_raw",
    "Tách bản ghi, sinh record_id", "Chuẩn hóa tỉnh, ngày, giá; lọc dòng hợp lệ", "Chọn giá đại diện, gắn cờ xung đột",
    "coffee_prices_daily", "Bổ sung chuỗi giá", "dim_date, dim_geography, dim_source, dim_price_series",
    "Tra khóa Dimension", "Kiểm tra và MERGE Fact", "fact_domestic_price", MART,
    dict(req="Khoảng ngày, số trang", resp="JSON: data[], meta", ok="Phản hồi đúng cửa sổ, đúng trang",
         put="Tệp JSON, metadata (SHA-256)", plan="Cửa sổ còn thiếu và 3 ngày gần nhất, đến hôm qua",
         ckpt="Checkpoint đủ trang", run="Số trang, trạng thái", read="Tệp JSON và CSV gốc",
         new="Bản ghi mới", ids="Bản ghi đã có", rawrec="raw_record_json", rej="Số dòng bị loại",
         valid="Giá > 0, VND/kg, tỉnh đã chuẩn hóa", canon="Một giá mỗi nguồn, tỉnh, ngày", dimin="Nguồn, tỉnh",
         dimout="Chuỗi giá mới", srow="Giá, cờ chất lượng, mã Bronze", fk="Khóa ngày, tỉnh, nguồn, chuỗi giá",
         cand="Dòng Fact ứng viên", merge="Thêm, cập nhật", exist="Khóa đã lưu", use="Giá theo tỉnh, ngày"), plan=True))

FLOWS["02_gia_london"] = ("Luồng 2. Giá kỳ hạn Robusta London", api_flow(
    2, "Giacaphe: báo giá trực tuyến", ["Gọi API, kiểm tra nhóm coffee_liffe", "Ghi lô gốc", "Lập báo cáo lần chạy"],
    "MinIO: london_futures/ (JSON, CSV)", LOG, "london_futures_raw",
    "Chọn hợp đồng gần nhất, quy về 7 cột", "Đổi kiểu số, kiểm tra OHLC, khối lượng", "Chọn một dòng mỗi ngày",
    "london_futures_daily", None, "dim_date, dim_source",
    "Tra khóa Dimension", "So với dòng đã lưu, chỉ ghi thêm", "fact_futures_price", MART,
    dict(req="Yêu cầu g=coffee", resp="JSON các hợp đồng", ok="Phản hồi đủ 16 trường", put="Tệp JSON, metadata (SHA-256)",
         plan="Số hợp đồng, mã hợp đồng", ckpt="Khóa tệp, SHA-256", run="Trạng thái, số bản ghi",
         read="JSON báo giá, CSV lịch sử", new="Bản ghi mới", ids="Bản ghi đã có", rawrec="Ngày, giá, KL, % đổi",
         rej="Số dòng theo cờ chất lượng", valid="Giá và cờ OHLC, khối lượng", canon="Ưu tiên CSV lịch sử",
         srow="Giá đóng cửa theo ngày", fk="Khóa ngày, nguồn", cand="Dòng Fact ứng viên", merge="Chỉ dòng mới",
         exist="Giá đã lưu", use="Giá USD/tấn theo ngày")))

FLOWS["03_ty_gia"] = ("Luồng 3. Tỷ giá", api_flow(
    3, "Google Finance qua Apps Script", ["Gọi API, kiểm tra hai cặp tiền", "Ghi lô gốc", "Lập báo cáo lần chạy"],
    "MinIO: exchange_rate/ (JSON, CSV, XLSX)", LOG, "exchange_rate_raw",
    "Đọc JSON, CSV, XLSX theo từng nguồn", "Chuẩn hóa cặp tiền, ngày, loại tỷ giá", "Loại trùng theo ưu tiên nguồn",
    "exchange_rate_ observations", "Bổ sung cặp tiền và nguồn", "dim_date, dim_currency_pair, dim_source",
    "Tra khóa Dimension", "So với dòng đã lưu, chỉ ghi thêm", "fact_exchange_rate", "Luồng 11 và Luồng 12",
    dict(req="Yêu cầu GET", resp="JSON USD_VND, EUR_VND", ok="Hai chuỗi không rỗng",
         put="Tệp JSON, metadata (SHA-256)", plan="Số quan sát, khoảng ngày", ckpt="Khóa tệp, SHA-256",
         run="Trạng thái, số bản ghi", read="Tệp gốc theo từng nguồn", new="Bản ghi mới", ids="Bản ghi đã có",
         rawrec="Ngày, giá đóng cửa", rej="Xung đột cùng lô: dừng", valid="Tỷ giá có tần suất, loại giá",
         canon="Một tỷ giá cho mỗi khóa", dimin="Cặp tiền, mã nguồn", dimout="Cặp tiền, nguồn mới",
         srow="Tỷ giá VND", fk="Khóa ngày, cặp tiền, nguồn", cand="Dòng Fact ứng viên", merge="Chỉ dòng mới",
         exist="Tỷ giá đã lưu", use="Tỷ giá hằng ngày")))

FLOWS["04_thoi_tiet"] = ("Luồng 4. Thời tiết", api_flow(
    4, "Open-Meteo Archive API", ["Gọi API theo tọa độ, kiểm tra đủ ngày", "Ghi lô gốc, đọc lại SHA-256",
                                  "Tìm ngày còn thiếu của 4 vị trí"],
    "MinIO: weather/ (JSON, CSV)", LOG, "weather_raw",
    "Tách từng ngày, kèm tọa độ trạm", "Chuẩn hóa đơn vị, kiểm tra miền giá trị", "Chọn lần tải mới nhất, gắn cờ khác biệt",
    "weather_daily", "Bổ sung vị trí quan trắc", "dim_date, dim_geography, dim_source, dim_weather_location",
    "Tra khóa Dimension", "Kiểm tra và MERGE Fact", "fact_weather_daily", MART,
    dict(req="Tọa độ, ngày, 7 biến", resp="JSON daily", ok="Đủ ngày, đủ 7 biến", put="Tệp JSON, metadata (SHA-256)",
         plan="Ngày còn thiếu và 3 ngày gần nhất", ckpt="Ngày đã có", run="Số trạm đạt, số trạm lỗi",
         read="Tệp JSON, CSV gốc", new="Bản ghi mới", ids="Bản ghi đã có", rawrec="Nhiệt độ, mưa theo ngày",
         rej="Có dòng sai: dừng ghi Silver", valid="Nhiệt min ≤ TB ≤ max, mưa ≥ 0", canon="Một dòng mỗi chuỗi, ngày",
         dimin="Mã chuỗi, tọa độ", dimout="Vị trí mới", srow="Số đo theo trạm, ngày", fk="Khóa ngày, tỉnh, nguồn, vị trí",
         cand="Dòng Fact ứng viên", merge="Thêm, cập nhật", exist="Khóa đã lưu", use="Mưa, nhiệt độ theo tỉnh"), plan=True))

FLOWS["05_nhien_lieu"] = ("Luồng 5. Giá nhiên liệu", end_at_fact(api_flow(
    5, "BBW: API commodity-spot-prices", ["Gọi API FUEL và kiểm tra đơn vị", "Ghi lô gốc", "Lập kế hoạch cửa sổ ngày"],
    "MinIO: fuel_prices/ (JSON, CSV)", LOG, "fuel_prices_raw",
    "Nhận diện kiểu tệp, tách bản ghi", "Chuẩn hóa mã chuỗi, vùng, đơn vị", "Chọn giá đại diện, tính % thay đổi",
    "fuel_price_ observations", "Bổ sung chuỗi nhiên liệu", "dim_date, dim_source, dim_fuel_series",
    "Tra khóa Dimension", "Kiểm tra và MERGE Fact", "fact_fuel_price", None,
    dict(req="Khoảng ngày, số trang", resp="JSON: data[], meta", ok="Phản hồi đúng cửa sổ, đúng trang",
         put="Tệp JSON, metadata (SHA-256)", plan="Cửa sổ còn thiếu và ngày gần nhất",
         ckpt="Checkpoint đủ trang", run="Số trang, trạng thái", read="Tệp JSON và CSV gốc",
         new="Bản ghi mới", ids="Bản ghi đã có", rawrec="raw_record_json", rej="Số dòng bị loại",
         valid="Giá > 0, đơn vị đã chuẩn hóa", canon="Một giá mỗi chuỗi, vùng, ngày",
         dimin="Mã chuỗi, vùng", dimout="Chuỗi mới", srow="Giá, % đổi, cờ chất lượng",
         fk="Khóa ngày, nguồn, chuỗi", cand="Dòng Fact ứng viên", merge="Thêm, cập nhật", exist="Khóa đã lưu",
         use="Giá theo ngày hiệu lực"), plan=True)))

FILE = dict(put="Tệp gốc, metadata (SHA-256)", ok="Nội dung tệp, miền, nguồn", cand="Dòng Fact ứng viên")

FLOWS["06_xuat_khau_thang"] = ("Luồng 6. Xuất khẩu cà phê theo tháng", end_at_fact(file_flow(
    6, "Cục Thống kê, Hải quan: 36 tệp CSV", ["Nhận tệp theo năm và loại biểu", "Ghi lô gốc",
       "Nhận diện 3 loại biểu, giữ nguyên ô", "Tìm hàng tháng, lấy dòng cà phê", "Đối chiếu tổng quốc gia giữa hai biểu",
       "Ánh xạ thị trường và tra khóa", "Kiểm tra số dòng, ghi thêm"],
    "MinIO: trade/ (nguoi2_customs_csv)", LOG, "coffee_trade_ monthly_raw", "coffee_trade_monthly", None,
    "dim_date, dim_destination, dim_geography, dim_source", "fact_coffee_trade_ monthly",
    None,
    FILE | dict(file="CSV xuất khẩu 2015–2026", read="36 tệp CSV", stop="Sai số tệp, sai loại biểu: dừng",
                new="Từng dòng biểu, SHA-256 của tệp", rawrec="Mảng ô của từng dòng", rej="Thiếu hàng tháng: dừng",
                valid="Lượng (tấn), trị giá (nghìn USD)", canon="141 dòng tổng, 1.171 dòng thị trường",
                srow="Năm, tháng, thị trường", fk="Khóa tháng, thị trường, nguồn", merge="Chỉ dòng mới",
                use="Lượng và trị giá tháng"))))

FLOWS["07_xuat_khau_nam"] = ("Luồng 7. Xuất khẩu cà phê theo năm", end_at_fact(file_flow(
    7, "Bảng xuất khẩu mã HS 090111 theo đối tác", ["Nhận tệp CSV lịch sử", "Ghi lô gốc", "Kiểm tra số dòng, tách dòng đối tác",
       "Xoay cột năm 2001–2024 thành dòng", "Chọn bản đại diện, đánh dấu tổng thế giới", "Tra khóa Dimension",
       "Kiểm tra số dòng, ghi Fact"],
    "MinIO: trade/", LOG, "coffee_trade_raw", "coffee_trade_annual", "Bổ sung đối tác và mã HS",
    "dim_year, dim_geography, dim_destination, dim_hs_product, dim_source", "fact_export",
    None,
    FILE | dict(file="CSV 162 đối tác, 24 năm", read="2 tệp CSV, 324 dòng", stop="Sai số tệp, số dòng: dừng",
                new="Dòng đối tác, vị trí trong tệp", rawrec="Trị giá từng năm", rej="Thiếu mã đối tác: dừng",
                valid="Đối tác, năm, nghìn USD", canon="162 đối tác × 24 năm", dimin="Mã đối tác, mã HS",
                dimout="Đối tác mới", srow="Trị giá theo đối tác, năm", fk="Khóa năm, đối tác, mã HS",
                merge="3.888 dòng", use="Trị giá năm"))))

FLOWS["08_san_xuat"] = ("Luồng 8. Diện tích, năng suất và sản lượng", file_flow(
    8, "Thống kê chính thức: CSV và 7 tệp DOCX", ["Nhận tệp CSV và DOCX", "Ghi lô gốc",
       "Đối chiếu SHA-256, đọc bảng trong tệp", "Đọc số, năm, địa lý", "Chọn bản đại diện, giữ ô thiếu là NULL",
       "Tra khóa, ghép ba chỉ tiêu", "Kiểm tra số dòng, thay bảng tạm"],
    "MinIO: area/, production/, coffee_statistics/", LOG, "coffee_area_raw, coffee_production_raw, coffee_statistics_raw",
    "coffee_area_annual, coffee_production_annual, coffee_statistics_ observations", None,
    "dim_year, dim_geography, dim_coffee_product, dim_source", "fact_production_v2_ staging", None,
    FILE | dict(file="CSV 2005–2024, bảng DOCX", read="Tệp gốc và metadata", stop="Sai SHA-256, sai số tệp: dừng",
                new="Dòng bảng và vị trí trong tệp", rawrec="Ô của từng dòng", rej="Năm không hợp lệ: dừng",
                valid="Nghìn ha, nghìn tấn, tấn/ha", canon="Quan sát theo năm, địa lý", srow="Ba chỉ tiêu và mã nguồn",
                fk="Khóa năm, địa lý, sản phẩm", merge="Thay toàn bộ", use="141 dòng đã kiểm tra"),
    promote=("Nâng cấp bảng chính (chạy riêng)", "fact_production", "Bảng V2, giữ bản sao V1")))

FLOWS["09_cung_cau_psd"] = ("Luồng 9. Cung cầu cà phê thế giới (USDA PSD)", file_flow(
    9, "USDA FAS: PSD Online", ["Nhận hai tệp psd_coffee.csv, psd.csv", "Ghi lô gốc", "Đối chiếu SHA-256, tách dòng",
       "Đưa dạng dọc và dạng ngang về một lược đồ", "Phân loại giá trị thiếu, sai số", "Chọn bản dọc, tra khóa",
       "Kiểm tra độ hạt, ghi Fact"],
    "MinIO: coffee_psd/", LOG, "coffee_psd_raw", "coffee_psd_ observations", "Bổ sung quốc gia PSD",
    "dim_year, dim_geography, dim_source", "fact_psd", MART,
    FILE | dict(file="CSV theo quốc gia, niên vụ", read="Hai tệp CSV và metadata", stop="Sai tên tệp, SHA-256: dừng",
                new="87.723 dòng", rawrec="Chỉ tiêu, đơn vị, giá trị", rej="Thiếu trường bắt buộc: dừng",
                valid="Niên vụ, chỉ tiêu, giá trị", canon="Giá trị và cờ chất lượng", dimin="Mã, tên quốc gia",
                dimout="Quốc gia mới", srow="Quan sát dạng dọc", fk="Khóa quốc gia, năm, nguồn",
                merge="87.704 dòng", use="Chỉ tiêu theo niên vụ")))

FLOWS["10_ton_kho"] = ("Luồng 10. Tồn kho Robusta", end_at_fact(file_flow(
    10, "ICE: 252 tệp tồn kho Robusta", ["Nhận tệp theo ngày chốt", "Ghi lô gốc",
        "Đối chiếu SHA-256, tách dòng cảng, GrandTotal", "Đọc ngày chốt, số lô", "So tổng các cảng với GrandTotal",
        "Tra khóa Dimension", "Chỉ nhận dòng khớp tổng, ghi Fact"],
    "MinIO: robusta_stock/", LOG, "robusta_stock_raw", "robusta_stock_port_daily, robusta_stock_totals_ daily",
    "Bổ sung cảng", "dim_date, dim_port, dim_source", "fact_robusta_stock_port, fact_robusta_stock_totals",
    None,
    FILE | dict(file="CSV theo ngày chốt", read="252 tệp CSV và metadata", stop="Sai SHA-256, thiếu tổng: dừng",
                new="Dòng cảng, dòng tổng", rawrec="Số lô theo trạng thái", rej="Loại bản ghi lạ: dừng",
                valid="Số lô theo cảng và tổng", canon="Dòng cảng; tổng kèm chênh lệch",
                dimin="Mã cảng", dimout="Cảng mới", srow="Tồn kho theo ngày chốt", fk="Khóa ngày, cảng, nguồn",
                merge="Dòng cảng, dòng tổng", use="Số lô theo cảng"))))

FLOWS["11_data_mart"] = ("Luồng 11. Data Mart và dashboard", (
    {"f1": ("gold", 0, 0, 0, "D11.1", "fact_domestic_price, fact_weather_daily"),
     "f2": ("gold", 0, 1, 1, "D11.2", "fact_domestic_price, fact_futures_price, fact_exchange_rate"),
     "f3": ("gold", 0, 2, 2, "D11.3", "fact_psd"),
     "p1": ("P", 1, 0, 0, "11.1", "Dựng mart giá và thời tiết"), "p2": ("P", 1, 1, 1, "11.2", "Dựng mart giá quốc tế"),
     "p3": ("P", 1, 2, 2, "11.3", "Dựng mart cung cầu"), "p4": ("P", 1, 3, 3, "11.4", "Kiểm tra khóa, ghi đè snapshot"),
     "m": ("gold", 0, 3, 4, "D11.4", "price_weather, robusta_international, supply_demand_ snapshot"),
     "p5": ("P", 1, 4, 4, "11.5", "Xuất Parquet, đếm lại số dòng"), "pq": ("raw", 2, 4, 5, "D11.5", "dashboard/data (Parquet)"),
     "ml": ("raw", 1, 6, 6, "D11.6", "output/ml (kết quả Luồng 12)"),
     "app": ("P", 1, 5, 5, "11.6", "Ứng dụng Streamlit: lọc, tính, vẽ"), "u": ("E", 0, 5, 5, "E11", "Người dùng dashboard")},
    [("f1", "p1", "Giá, mưa, nhiệt độ", 0), ("f2", "p2", "Giá, London, tỷ giá", 0), ("f3", "p3", "Chỉ tiêu theo niên vụ", 0),
     ("p1", "p4", "Giá kèm thời tiết", "lane", 3.2, .25), ("p2", "p4", "Giá quy đổi VND/kg", "lane", 2.2, -.25),
     ("p3", "p4", "Cung cầu", 0), ("p4", "m", "Snapshot Iceberg mới", 0),
     ("m", "p5", "Ba mart", 0), ("p5", "pq", "Tệp Parquet", -.2), ("pq", "p5", "Số dòng đọc lại", .2),
     ("pq", "app", "Dữ liệu ba mart", 0), ("ml", "app", "Dự báo, điểm số", 0),
     ("u", "app", "Tỉnh, khoảng ngày", -.2), ("app", "u", "Biểu đồ, bảng số", .2)]))

FLOWS["12_du_bao"] = ("Luồng 12. Dự báo giá hằng ngày", (
    {"s": ("silver", 0, -.33, -.04, "D12.1", "coffee_prices_daily, london_futures_daily"),
     "fx": ("gold", 2, 0, 0, "D12.2", "fact_exchange_rate"), "p1": ("P", 1, 0, 0, "12.1", "Ghép giá, London, tỷ giá theo ngày"),
     "mart": ("gold", 0, .04, 1, "D12.3", "mart_robusta_forecast_ input_daily"),
     "p2": ("P", 1, 1, 1, "12.2", "Xuất Parquet, đếm lại số dòng"), "pq": ("raw", 2, 1, 3, "D12.4", "dashboard/data (Parquet)"),
     "p3": ("P", 1, 2, 2, "12.3", "So sánh 5 mô hình, chọn mô hình"),
     "cmp": ("raw", 0, 2, 2, "D12.5", "output/ml/ model_comparison"),
     "p4": ("P", 1, 3, 3, "12.4", "Ước lượng khoảng giá"), "ff": ("raw", 0, 3, 5.96, "D12.6", "output/ml/ factor_forecast"),
     "p5": ("P", 1, 4, 4, "12.5", "Lọc các phiên bản báo giá"), "bbw": ("raw", 2, 3.48, 3.96, "D1.1", "MinIO: lô gốc BBW (Luồng 1)"),
     "ver": ("raw", 2, 4.04, 4.88, "D12.7", "bbw_quote_ versions.csv"),
     "p6": ("P", 1, 5, 5, "12.6", "Chấm dự báo cũ, ghi dự báo mới"), "sql": ("log", 2, 4.96, 6, "D12.8", "Sổ dự báo (SQLite)"),
     "app": ("R", 1, 6, 6, "", "Luồng 11: dashboard"), "cmp2": ("raw", 0, 6.04, 6.33, "D12.5", "output/ml/ model_comparison")},
    [("s", "p1", "Giá nội địa, giá London", -.25), ("fx", "p1", "USD/VND (giá đóng cửa)", 0),
     ("p1", "mart", "Một dòng mỗi tỉnh, ngày", .25), ("mart", "p2", "Giá kèm ngày quan sát", 0),
     ("p2", "pq", "Tệp Parquet", 0), ("pq", "p3", "Chuỗi giá", 0), ("p3", "cmp", "Điểm số, dự báo +1, +7", 0),
     ("pq", "p4", "Chuỗi giá", 0), ("p4", "ff", "Năm phân vị 5–95%", 0), ("cmp2", "app", "Dự báo điểm", .25),
     ("ff", "app", "Khoảng giá", -.25), ("ff", "p6", "Dự báo vừa chạy", 0),
     ("ver", "p6", "Giá, giờ thu được", -.45), ("p6", "sql", "Dự báo, điểm", .1, "above"), ("sql", "p6", "Chưa chấm", .42),
     ("sql", "app", "Sai số thực tế", 0), ("p5", "ver", "Phiên bản giá", .25), ("bbw", "p5", "JSON, giờ phản hồi", -.25)]))


def grid(nodes, height):
    """Tọa độ (x, y, rộng, cao) của từng ô; các hàng chia đều chiều cao ảnh."""
    rows = max(n[3] for n in nodes.values() if n[1] == 1) + 1
    pitch = height / (rows - 1 + FILL)
    h, boxes = FILL * pitch, {}
    for key, (_, col, r0, r1, _, _) in nodes.items():
        y0 = r0 * pitch + (0 if isinstance(r0, int) else h / 2)
        y1 = r1 * pitch + (h if isinstance(r1, int) else h / 2)
        boxes[key] = (COLX[col], y0, COLW[col], y1 - y0)
    return boxes


def wrap(text, width):
    return "\n".join(textwrap.wrap(text, width, break_long_words=False, break_on_hyphens=False)).replace("_ ", "_")


def route(nodes, boxes, edge):
    """Các điểm của mũi tên (cm, y hướng xuống), vị trí nhãn, canh lề và số ký tự mỗi dòng nhãn."""
    a, b, _, off = edge[:4]
    (xa, ya, wa, ha), (xb, yb, wb, hb) = boxes[a], boxes[b]
    if off == "skip":  # vòng bên trái, bỏ qua một tiến trình
        x = xa - .27
        return [(xa, ya + ha - .1), (x, ya + ha - .1), (x, yb + .15), (xb, yb + .15)], (x - .1, (ya + ha + yb) / 2), "right", "center", 18
    if off == "lane":  # vòng bên phải, qua khoảng trống
        x, y = xa + wa + edge[4], yb + hb / 2 + edge[5]
        return ([(xa + wa, ya + ha / 2), (x, ya + ha / 2), (x, y), (xb + wb, y)],
                (xa + wa + .12, ya + ha / 2 - .07), "left", "bottom", 17)
    if nodes[a][1] == nodes[b][1]:
        down = yb > ya
        y0, y1 = (ya + ha, yb) if down else (ya, yb + hb)
        x = xa + wa / 2
        return [(x, y0), (x, y1)], (x + .12, (y0 + y1) / 2), "left", "center", 22 if len(edge[2]) <= 40 else 26
    _, yp, _, hp = boxes[a if nodes[a][1] == 1 else b]
    y = yp + hp / 2 + off
    x0, x1 = (xa + wa, xb) if xb > xa else (xa, xb + wb)
    up = off <= 0 or "above" in edge
    narrow = "narrow" in edge
    return [(x0, y), (x1, y)], ((x0 + x1) / 2 - .17 * narrow, y - .06 if up else y + .07), "center", "bottom" if up else "top", 12 if narrow else 16


def render_png(name, nodes, edges):
    width, height = WIDTH, HEIGHT.get(name, 15)
    boxes_cm = grid(nodes, height)
    plt.rcParams["font.family"] = "Arial"
    fig = plt.figure(figsize=((width + .2) / 2.54, (height + .2) / 2.54))
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_xlim(-.1, width + .1)
    ax.set_ylim(height + .1, -.1)
    ax.axis("off")
    texts, lines = [], []
    for key, (kind, _, _, _, code, text) in nodes.items():
        x, y, w, h = boxes_cm[key]
        fill, line = COLORS[kind]
        if kind in ("P", "R"):
            ax.add_patch(FancyBboxPatch((x + .12, y + .12), w - .24, h - .24, boxstyle="round,pad=0.12,rounding_size=.2",
                                        fc=fill, ec=line, lw=1, ls="--" if kind == "R" else "-"))
        else:
            ax.add_patch(Rectangle((x, y), w, h, fc=fill, ec=line, lw=1))
        s = CODE if code else 0
        if code:
            if kind != "P":
                ax.plot([x + s, x + s], [y, y + h], color=line, lw=1)
            ax.text(x + s / 2, y + h / 2, code, ha="center", va="center", fontsize=8.6 if kind == "P" else 6.6, weight="bold", color=line)
        big = kind in ("P", "R")
        t = ax.text(x + s + (w - s) / 2, y + h / 2, wrap(text, 27 if big else 22), ha="center", va="center",
                    fontsize=7.6 if big else 6.7, linespacing=1.12)
        texts.append((t, (x + s, x + w, y, y + h), text))
    for edge in edges:
        pts, (lx, ly), ha, va, n = route(nodes, boxes_cm, edge)
        lines += zip(pts, pts[1:])
        ax.plot(*zip(*pts), color="#33415C", lw=.9, solid_joinstyle="round")
        ax.annotate("", xy=pts[-1], xytext=((pts[-2][0] + pts[-1][0]) / 2, (pts[-2][1] + pts[-1][1]) / 2),
                    arrowprops=dict(arrowstyle="-|>", color="#33415C", lw=.9, shrinkA=0, shrinkB=0, mutation_scale=8))
        texts.append((ax.text(lx, ly, wrap(edge[2], n), ha=ha, va=va, fontsize=6.6, color="#222222", linespacing=1.08), None, edge[2]))
    fig.canvas.draw()
    inv, boxes = ax.transData.inverted(), []
    for t, limit, text in texts:
        e = t.get_window_extent().transformed(inv)
        x0, x1, y0, y1 = min(e.x0, e.x1), max(e.x0, e.x1), min(e.y0, e.y1), max(e.y0, e.y1)
        if limit and (x0 < limit[0] + .02 or x1 > limit[1] - .02 or y0 < limit[2] + .02 or y1 > limit[3] - .02):
            print(f"TRÀN Ô {name}: {text}")
        if x0 < -.09 or x1 > width + .09 or y0 < -.09 or y1 > height + .09:
            print(f"RA NGOÀI ẢNH {name}: {text}")
        boxes.append((x0, x1, y0, y1, text, bool(limit)))
    for i, (x0, x1, y0, y1, text, inside) in enumerate(boxes):
        if inside:
            continue
        for key, (cx, cy, w, h) in boxes_cm.items():
            if x0 < cx + w - .01 and x1 > cx + .01 and y0 < cy + h - .01 and y1 > cy + .01:
                print(f"NHÃN ĐÈ Ô {name}: {text} / {nodes[key][5]}")
        for (ax0, ay0), (ax1, ay1) in lines:
            if x0 < max(ax0, ax1) and x1 > min(ax0, ax1) and y0 < max(ay0, ay1) and y1 > min(ay0, ay1) or (
                    ay0 == ay1 and y0 < ay0 < y1 and x0 < max(ax0, ax1) and x1 > min(ax0, ax1)) or (
                    ax0 == ax1 and x0 < ax0 < x1 and y0 < max(ay0, ay1) and y1 > min(ay0, ay1)):
                print(f"NHÃN ĐÈ MŨI TÊN {name}: {text}")
        for ox0, ox1, oy0, oy1, other, _ in boxes[i + 1:]:
            if x0 < ox1 and x1 > ox0 and y0 < oy1 and y1 > oy0:
                print(f"NHÃN ĐÈ NHAU {name}: {text} / {other}")
    fig.savefig(OUT / f"{name}.png", dpi=260, facecolor="white")
    plt.close(fig)


def drawio_page(name, title, nodes, edges):
    px = 40
    boxes = grid(nodes, HEIGHT.get(name, 15))
    ids, cells = {}, []
    html = lambda s: s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("_ ", "_<br>")
    geo = lambda x, y, w, h: f'<mxGeometry x="{x:.0f}" y="{y:.0f}" width="{w:.0f}" height="{h:.0f}" as="geometry"/>'
    for i, (key, (kind, _, _, _, code, text)) in enumerate(nodes.items()):
        ids[key] = f"n{i}"
        x, y, w, h = (v * px for v in boxes[key])
        fill, line = COLORS[kind]
        big = kind in ("P", "R")
        style = f"whiteSpace=wrap;html=1;fillColor={fill};strokeColor={line};fontFamily=Arial;fontSize={11 if big else 9};"
        style += "rounded=1;" if big else ""
        style += "dashed=1;" if kind == "R" else ""
        style += f"spacingLeft={CODE * px:.0f};" if code else ""
        cells.append(f'<mxCell id="n{i}" value={quoteattr(html(text))} style="{style}" vertex="1" parent="1">{geo(x + 40, y + 40, w, h)}</mxCell>')
        if code:
            cells.append(f'<mxCell id="n{i}c" value="{code}" style="whiteSpace=wrap;html=1;fillColor=none;'
                         f'strokeColor={"none" if big else line};fontColor={line};fontStyle=1;fontFamily=Arial;fontSize={12 if big else 9};" '
                         f'vertex="1" parent="n{i}">{geo(0, 0, CODE * px, h)}</mxCell>')
    for j, edge in enumerate(edges):
        a, b, label = edge[:3]
        pts, (lx, ly), ha, va, n = route(nodes, boxes, edge)
        (xa, ya, wa, h1), (xb, yb, wb, h2) = boxes[a], boxes[b]
        style = ("endArrow=block;endFill=1;html=1;rounded=0;strokeColor=#33415C;"
                 f"exitX={(pts[0][0] - xa) / wa:.3f};exitY={(pts[0][1] - ya) / h1:.3f};exitDx=0;exitDy=0;"
                 f"entryX={(pts[-1][0] - xb) / wb:.3f};entryY={(pts[-1][1] - yb) / h2:.3f};entryDx=0;entryDy=0;")
        way = "".join(f'<mxPoint x="{x * px + 40:.0f}" y="{y * px + 40:.0f}"/>' for x, y in pts[1:-1])
        way = f'<Array as="points">{way}</Array>' if way else ""
        cells.append(f'<mxCell id="e{j}" style="{style}" edge="1" parent="1" source="{ids[a]}" target="{ids[b]}">'
                     f'<mxGeometry relative="1" as="geometry">{way}</mxGeometry></mxCell>')
        tw, th = (4.4 if n > 20 else 1.5 if n == 12 else 1.9) * px, 24
        x = lx * px + 40 - {"center": tw / 2, "left": 0, "right": tw}[ha]
        y = ly * px + 40 - {"center": th / 2, "top": 0, "bottom": th}[va]
        style = (f"text;html=1;whiteSpace=wrap;align={ha};verticalAlign={'middle' if va == 'center' else va};"
                 "fontFamily=Arial;fontSize=9;strokeColor=none;fillColor=none;spacing=0;")
        cells.append(f'<mxCell id="t{j}" value={quoteattr(html(label))} style="{style}" vertex="1" parent="1">{geo(x, y, tw, th)}</mxCell>')
    return (f'<diagram id="{name}" name={quoteattr(title)}><mxGraphModel grid="1" gridSize="10" page="1" pageWidth="827" '
            f'pageHeight="1169"><root><mxCell id="0"/><mxCell id="1" parent="0"/>{"".join(cells)}</root></mxGraphModel></diagram>')


if __name__ == "__main__":
    pages = []
    for name, (title, (nodes, edges)) in FLOWS.items():
        process = {k for k, n in nodes.items() if n[0] in ("P", "R")}
        assert {x for e in edges for x in e[:2]} == set(nodes), name
        assert all(e[0] in process or e[1] in process for e in edges), name  # dữ liệu chỉ đi qua tiến trình
        for k in (k for k in process if nodes[k][0] == "P"):  # tiến trình phải có luồng vào và luồng ra
            assert any(e[0] == k for e in edges) and any(e[1] == k for e in edges), (name, k)
        render_png(name, nodes, edges)
        pages.append(drawio_page(name, title, nodes, edges))
    (OUT / "DFD_cac_luong_ETL.drawio").write_text(
        f'<mxfile host="app.diagrams.net">{"".join(pages)}</mxfile>', encoding="utf-8")
    print(len(pages), "DFD")
