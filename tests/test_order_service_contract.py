def test_order_items_are_aggregated_and_sorted():
    items=[{"sku_id":"SKU2","quantity":1},{"sku_id":"SKU1","quantity":2},{"sku_id":"SKU2","quantity":2}]
    merged={}
    for x in items: merged[x["sku_id"]]=merged.get(x["sku_id"],0)+x["quantity"]
    assert [{"sku_id":k,"quantity":v} for k,v in sorted(merged.items())]==[
        {"sku_id":"SKU1","quantity":2},{"sku_id":"SKU2","quantity":3}]
