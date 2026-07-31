"""
Tests for the budget optimizer's RULE-BASED FALLBACK path — the logic
that kicks in when the trained ML model (regression.pkl) isn't
available. This is the exact safety net discussed in code review: the
app should degrade gracefully, not crash, when the model can't load.

We force the fallback path with monkeypatch instead of deleting the
real model file, so these tests never touch your actual ML model.
"""
import app


FAKE_PRODUCTS = [
    {"id": 1, "name": "Rice", "price_per_unit": 50.0, "base_unit": "kg", "aliases": "", "is_active": 1, "category": "Staples"},
    {"id": 2, "name": "Milk", "price_per_unit": 30.0, "base_unit": "litre", "aliases": "", "is_active": 1, "category": "Dairy"},
    {"id": 3, "name": "Chips", "price_per_unit": 20.0, "base_unit": "piece", "aliases": "", "is_active": 1, "category": "Snacks"},
]


def force_fallback_path(monkeypatch):
    """Simulates the ML model being unavailable, so optimize_budget_plan
    must use its rule-based fallback instead."""
    monkeypatch.setattr(app, "fetch_products", lambda include_inactive=False: FAKE_PRODUCTS)
    monkeypatch.setattr(app, "load_budget_model", lambda: None)


class TestOptimizeBudgetPlanFallback:
    def test_rejects_zero_or_negative_budget(self):
        result, status = app.optimize_budget_plan(0)
        assert status == 400
        result, status = app.optimize_budget_plan(-50)
        assert status == 400

    def test_no_active_products_returns_404(self, monkeypatch):
        monkeypatch.setattr(app, "fetch_products", lambda include_inactive=False: [])
        result, status = app.optimize_budget_plan(500)
        assert status == 404

    def test_fallback_never_exceeds_budget(self, monkeypatch):
        force_fallback_path(monkeypatch)
        result, status = app.optimize_budget_plan(100)
        assert status == 200
        assert result["total"] <= 100

    def test_fallback_returns_chosen_items_within_budget(self, monkeypatch):
        force_fallback_path(monkeypatch)
        result, status = app.optimize_budget_plan(100)
        assert status == 200
        assert len(result["items"]) > 0
        # every chosen item's line_total should add up correctly
        computed_total = sum(item["line_total"] for item in result["items"])
        assert round(computed_total, 2) == round(result["total"], 2)

    def test_very_small_budget_returns_empty_or_valid_plan_not_a_crash(self, monkeypatch):
        force_fallback_path(monkeypatch)
        result, status = app.optimize_budget_plan(1)  # too small for any item
        assert status == 200
        assert result["total"] <= 1

    def test_preferred_category_filter_only_returns_that_category(self, monkeypatch):
        force_fallback_path(monkeypatch)
        result, status = app.optimize_budget_plan(200, preferred_category="Dairy")
        assert status == 200
        for item in result["items"]:
            assert item["category"].lower() == "dairy"

    def test_unknown_preferred_category_returns_404(self, monkeypatch):
        force_fallback_path(monkeypatch)
        result, status = app.optimize_budget_plan(200, preferred_category="Electronics")
        assert status == 404