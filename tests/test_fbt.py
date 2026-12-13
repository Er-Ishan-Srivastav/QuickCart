from ml.build_basket_recommendations import _detect_columns


def test_detect_columns_standard():
    assert _detect_columns(["order_id", "sku_id", "qty"]) == ("order_id", "sku_id")


def test_detect_columns_case_insensitive():
    assert _detect_columns(["Order_ID", "Product_SKU", "price"]) == ("Order_ID", "Product_SKU")
