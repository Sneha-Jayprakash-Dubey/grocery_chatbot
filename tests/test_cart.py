"""
Tests for remove_item_from_cart — the logic that decrements or removes
line items when a customer says things like "remove 1 milk".
"""
import app


def make_cart():
    return [
        {"item_id": 1, "item": "Milk", "qty": 2, "line_total": 100, "price_per_unit": 50},
        {"item_id": 2, "item": "Bread", "qty": 1, "line_total": 40, "price_per_unit": 40},
    ]


class TestRemoveItemFromCart:
    def test_partial_removal_reduces_quantity(self):
        cart = make_cart()
        product = {"id": 1, "name": "Milk"}
        app.remove_item_from_cart(cart, product, qty_to_remove=1)
        milk_row = next(r for r in cart if r["item_id"] == 1)
        assert milk_row["qty"] == 1
        assert milk_row["line_total"] == 50

    def test_full_removal_drops_the_line_item(self):
        cart = make_cart()
        product = {"id": 1, "name": "Milk"}
        app.remove_item_from_cart(cart, product, qty_to_remove=2)
        assert all(r["item_id"] != 1 for r in cart)
        assert len(cart) == 1

    def test_removing_more_than_present_does_not_crash_or_go_negative(self):
        cart = make_cart()
        product = {"id": 1, "name": "Milk"}
        app.remove_item_from_cart(cart, product, qty_to_remove=10)
        milk_rows = [r for r in cart if r["item_id"] == 1]
        assert milk_rows == []  # fully removed, not negative

    def test_removing_item_not_in_cart_leaves_cart_unchanged(self):
        cart = make_cart()
        product = {"id": 999, "name": "Nonexistent"}
        original_len = len(cart)
        app.remove_item_from_cart(cart, product, qty_to_remove=1)
        assert len(cart) == original_len

    def test_matches_by_item_name_when_id_missing(self):
        cart = [{"item_id": None, "item": "Bread", "qty": 1, "line_total": 40, "price_per_unit": 40}]
        product = {"id": None, "name": "Bread"}
        app.remove_item_from_cart(cart, product, qty_to_remove=1)
        assert cart == []