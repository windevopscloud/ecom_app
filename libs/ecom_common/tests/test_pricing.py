from ecom_common import pricing

COUPONS = '[{"code":"WELCOME10","percent":10},{"code":"SAVE20","amount_cents":2000,"min_cents":10000},{"code":"FREESHIP","free_shipping":true}]'


def _env(monkeypatch) -> None:
    monkeypatch.setenv("COUPONS", COUPONS)
    monkeypatch.setenv("SHIPPING_CENTS", "500")
    monkeypatch.setenv("FREE_SHIPPING_OVER_CENTS", "10000")
    monkeypatch.setenv("TAX_PERCENT", "8")


def test_plain_cart(monkeypatch) -> None:
    _env(monkeypatch)
    s = pricing.summarize(5000)
    assert (s["discount_cents"], s["shipping_cents"], s["tax_cents"], s["total_cents"]) == (0, 500, 400, 5900)


def test_percent_coupon_and_free_shipping_threshold(monkeypatch) -> None:
    _env(monkeypatch)
    s = pricing.summarize(12000, "welcome10")
    assert s["coupon"] == "WELCOME10" and s["discount_cents"] == 1200
    assert s["shipping_cents"] == 0  # 10800 after the discount is over the free shipping limit
    assert s["total_cents"] == 10800 + round(10800 * 0.08)


def test_minimum_and_unknown_coupon(monkeypatch) -> None:
    _env(monkeypatch)
    assert pricing.summarize(5000, "SAVE20")["coupon_error"] and pricing.summarize(5000, "SAVE20")["discount_cents"] == 0
    assert pricing.summarize(5000, "NOPE")["coupon_error"]
    assert pricing.summarize(15000, "SAVE20")["discount_cents"] == 2000


def test_free_shipping_coupon_and_empty_cart(monkeypatch) -> None:
    _env(monkeypatch)
    assert pricing.summarize(3000, "FREESHIP")["shipping_cents"] == 0
    assert pricing.summarize(0)["total_cents"] == 0
