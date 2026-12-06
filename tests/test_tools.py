"""Unit tests for reviewed operator helper scripts."""

from __future__ import annotations

from scripts.run_athena_queries import _parameters, _sql_string_literal


def test_athena_parameters_are_quoted_sql_string_literals():
    sql = "SELECT * FROM ecommerce_gold.inventory_summary WHERE ingestion_date = ?"

    params = _parameters(sql, "2026-11-23", [])

    assert params == ["'2026-11-23'"]


def test_athena_parameters_escape_embedded_quotes():
    assert _sql_string_literal("O'Brien") == "'O''Brien'"
    assert _parameters("SELECT ?", "2026-11-23", ["a'b"]) == ["'2026-11-23'", "'a''b'"]


def test_athena_parameters_are_empty_without_placeholders():
    assert _parameters("SELECT 1", "2026-11-23", ["ignored"]) == []
