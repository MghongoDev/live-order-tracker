from producer import PRODUCTS, TOWNS, make_order


def test_order_has_expected_fields():
    order = make_order()
    assert set(order) == {
        "order_id",
        "town",
        "product",
        "qty",
        "unit_price",
        "ts",
        "customer",
        "shop",
    }
    assert order["customer"]
    assert order["shop"]
    assert order["ts"] > 0


def test_orders_use_kenyan_towns():
    seen = {make_order()["town"] for _ in range(300)}
    assert seen <= set(TOWNS)
    assert len(seen) > 1


def test_product_price_matches_catalogue():
    for _ in range(100):
        order = make_order()
        assert order["unit_price"] == PRODUCTS[order["product"]]


def test_qty_is_between_one_and_five():
    for _ in range(100):
        assert 1 <= make_order()["qty"] <= 5


def test_order_ids_are_unique():
    ids = {make_order()["order_id"] for _ in range(300)}
    assert len(ids) == 300


def test_order_revenue_is_positive():
    for _ in range(50):
        order = make_order()
        assert order["qty"] * order["unit_price"] > 0
