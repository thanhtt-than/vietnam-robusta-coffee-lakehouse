from src.bronze.crawl_petrolimex_fuel import SLUG, parse_table, product, valid


def test_product_labels_as_ocr_reads_them():
    assert product("E5 RON 92 ML'pc 2") == "XANG_E5_RON92"
    assert product("Xäng sinh hoc E5 RON 92-11") == "XANG_E5_RON92"
    assert product("EIO RON 95 ML'pc 3") == "XANG_RON95_III"
    assert product("Xäng RON 95-lll") == "XANG_RON95_III"
    assert product("Xäng RON 95-V") == "XANG_RON95_V"
    assert product("Diézen O,05S-ll") == "DO_0_05S"
    assert product("Diézen o,001S ML'pc 5") == "DO_0_001S"
    assert product("Diézen o,oss-ll") == "DO_0_05S"   # 2020 image, 0,05S misread
    assert product("Diézen O,OOIS mü'C 5") == "DO_0_001S"   # 0,001S misread
    assert product("Dåu Mazut 180 0,5S") is None


def test_parse_table_reads_region_columns_per_row():
    line = lambda y, *words: {"y": y, "words": [{"x": x, "t": t} for x, t in words]}  # noqa: E731
    lines = [line(46, (699, "Vüng"), (773, "1")),
             line(107, (507, "Dbng/l(t")), line(112, (705, "17.920")), line(112, (867, "18.270")),
             line(113, (78, "E5"), (116, "RON"), (180, "92")),
             line(146, (507, "Dbng/l(t")), line(148, (704, "23.800")), line(148, (865, "24.270")),
             line(149, (9, "Diézen"), (97, "o,05S"))]
    prices = parse_table(lines)
    assert prices["XANG_E5_RON92"][1:] == (17920, 18270)
    assert prices["DO_0_05S"][1:] == (23800, 24270)
    assert valid(prices)
    assert not valid({**prices, "DO_0_05S": ("x", 2380, 2427)})   # a dropped digit is rejected


def test_grade_token_is_not_a_price():
    line = lambda y, *words: {"y": y, "words": [{"x": x, "t": t} for x, t in words]}  # noqa: E731
    prices = parse_table([line(10, (9, "Dlézen"), (97, "0,001"), (171, "Mlpc"), (704, "25.900"), (865, "26.410"))])
    assert prices["DO_0_001S"][1:] == (25900, 26410)


def test_slug_dates():
    m = SLUG.search("petrolimex-dieu-chinh-gia-xang-dau-tu-15-gio-30-ngay-15-01-2020.html")
    assert tuple(map(int, m.groups())) == (15, 30, 15, 1, 2020)
    assert SLUG.search("petrolimex-dieu-chinh-gia-xang-dau-tu-15-gio-00-phut-ngay-24-9-2026.html")
    m = SLUG.search("petrolimex-giam-gia-xang-dau-tu-15-gio-ngay-14-02-2020.html")
    assert tuple(int(g or 0) for g in m.groups()) == (15, 0, 14, 2, 2020)
