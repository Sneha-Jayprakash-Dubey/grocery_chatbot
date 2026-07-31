"""
Tests for text normalization, unit canonicalization, and quantity
conversion — the functions that turn a raw user message like
"add 2kg aloo" into something the rest of the app can act on.
"""
import app


class TestNormalizeText:
    def test_lowercases_and_collapses_whitespace(self):
        assert app.normalize_text("  Hello   WORLD  ") == "hello world"

    def test_converts_half_to_numeral(self):
        assert "0.5" in app.normalize_text("half kg milk")

    def test_converts_aadha_to_numeral(self):
        assert "0.5" in app.normalize_text("aadha kilo aloo")

    def test_hinglish_word_gets_mapped(self):
        # "aloo" should map to its English product name via HINGLISH_MAP
        normalized = app.normalize_text("aloo chahiye")
        assert "aloo" not in normalized or app.HINGLISH_MAP.get("aloo") in normalized

    def test_empty_string_does_not_crash(self):
        assert app.normalize_text("") == ""

    def test_already_normalized_text_is_unchanged(self):
        assert app.normalize_text("hello world") == "hello world"


class TestCanonicalUnit:
    def test_recognizes_known_unit(self):
        # Pick a real key from the app's own UNIT_ALIASES so this test
        # stays correct even if the alias list changes
        sample_alias = next(iter(app.UNIT_ALIASES))
        expected = app.UNIT_ALIASES[sample_alias]
        assert app.canonical_unit(sample_alias) == expected

    def test_unknown_unit_returns_none(self):
        assert app.canonical_unit("banana-units") is None

    def test_none_input_returns_none(self):
        assert app.canonical_unit(None) is None

    def test_is_case_insensitive(self):
        sample_alias = next(iter(app.UNIT_ALIASES))
        assert app.canonical_unit(sample_alias.upper()) == app.canonical_unit(sample_alias.lower())


class TestConvertQuantityToBase:
    def test_same_unit_no_conversion_needed(self):
        qty, error = app.convert_quantity_to_base(5, "kg", "kg")
        assert qty == 5
        assert error is None

    def test_grams_to_kg(self):
        qty, error = app.convert_quantity_to_base(500, "g", "kg")
        assert qty == 0.5
        assert error is None

    def test_kg_to_grams(self):
        qty, error = app.convert_quantity_to_base(2, "kg", "g")
        assert qty == 2000
        assert error is None

    def test_ml_to_litre(self):
        qty, error = app.convert_quantity_to_base(250, "ml", "litre")
        assert qty == 0.25
        assert error is None

    def test_dozen_to_piece(self):
        qty, error = app.convert_quantity_to_base(1, "dozen", "piece")
        assert qty == 12
        assert error is None

    def test_incompatible_unit_returns_error_not_crash(self):
        qty, error = app.convert_quantity_to_base(5, "litre", "kg")
        assert qty is None
        assert error is not None
        assert "kg" in error

    def test_no_input_unit_defaults_to_base_unit(self):
        qty, error = app.convert_quantity_to_base(3, None, "kg")
        assert qty == 3
        assert error is None