# tests/bdi/parsers/test_common.py

"""
Unit tests for bdi/parsers/_common.py — the strict BDI table reader and
the shared helpers. Uses a small synthetic schema; the real report
layouts are covered by the per-report tests with B3 fixtures.
"""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import pytest

from b3_data_collector.bdi.parsers._common import (
    PERPETUAL_EXPIRY,
    TABLE_FOOTER,
    BDIFormatError,
    ColumnKind,
    ColumnSpec,
    ReportSchema,
    parse_percentage,
    read_bdi_table,
)

SCHEMA = ReportSchema(
    report  = "DummyReport",
    footer  = TABLE_FOOTER,
    columns = (
        ColumnSpec("Símbolo",    "symbol",    ColumnKind.TEXT),
        ColumnSpec("Data",       "day",       ColumnKind.DATE),
        ColumnSpec("Quantidade", "quantity",  ColumnKind.INTEGER),
        ColumnSpec("Dias",       "days",      ColumnKind.INTEGER_THOUSANDS),
        ColumnSpec("Preço",      "price",     ColumnKind.DECIMAL),
        ColumnSpec("Ativo",      "is_active", ColumnKind.BOOLEAN),
    ),
)

HEADER = "Símbolo;Data;Quantidade;Dias;Preço;Ativo"
PREAMBLE = "Descrição longa do relatório, como a B3 escreve \nGlossário;https://example.com\n\n"


def _file(*data_lines: str, preamble: str = PREAMBLE, header: str = HEADER,
          footer: str = TABLE_FOOTER) -> bytes:
    return (preamble + "\n".join([header, *data_lines, footer])).encode("utf-8-sig")


class TestHelpers:
    def test_perpetual_expiry_is_year_9999_december_31st(self):
        assert PERPETUAL_EXPIRY == date(9999, 12, 31)

    def test_parse_percentage_converts_comma_decimal_and_percent_sign(self):
        result = parse_percentage(pd.Series(["2,92%", "1,50"]))

        assert result.iloc[0] == pytest.approx(0.0292)
        assert result.iloc[1] == pytest.approx(0.0150)
        assert result.dtype == "float64"


class TestLayout:
    def test_parses_rows_with_declared_names_and_dtypes(self):
        df = read_bdi_table(_file("ABC;30/06/2026;10;1.114;0,25;true"), SCHEMA)

        assert list(df.columns) == ["symbol", "day", "quantity", "days", "price", "is_active"]
        assert df.dtypes.astype(str).tolist() == [
            "string", "datetime64[us]", "Int64", "Int64", "float64", "boolean",
        ]
        row = df.iloc[0]
        assert row["symbol"] == "ABC"
        assert row["day"] == pd.Timestamp("2026-06-30")
        assert row["quantity"] == 10
        assert row["days"] == 1114
        assert row["price"] == pytest.approx(0.25)
        assert bool(row["is_active"]) is True

    def test_header_is_found_after_a_preamble_of_any_length(self):
        preamble = "Uma linha\nOutra linha \nMais uma\nGlossário;https://example.com\n\n"

        df = read_bdi_table(_file("ABC;-;-;-;-;-", preamble=preamble), SCHEMA)

        assert len(df) == 1

    def test_bom_is_not_part_of_the_first_column_name(self):
        content = (HEADER + "\nABC;-;-;-;-;-\n" + TABLE_FOOTER).encode("utf-8-sig")

        assert len(read_bdi_table(content, SCHEMA)) == 1

    def test_crlf_line_endings_are_accepted(self):
        content = _file("ABC;-;-;-;-;-").replace(b"\n", b"\r\n")

        assert len(read_bdi_table(content, SCHEMA)) == 1

    def test_reads_from_path(self, tmp_path):
        path = tmp_path / "report.csv"
        path.write_bytes(_file("ABC;-;-;-;-;-"))

        assert len(read_bdi_table(path, SCHEMA)) == 1

    def test_changed_header_fails_with_expected_and_found(self):
        content = _file("ABC;-;-;-;-;-", header="Símbolo;Data;Qtd;Dias;Preço;Ativo")

        with pytest.raises(BDIFormatError, match="header not found") as raised:
            read_bdi_table(content, SCHEMA)

        assert HEADER in str(raised.value)
        assert "Qtd" in str(raised.value)

    def test_extra_column_in_header_fails(self):
        content = _file("ABC;-;-;-;-;-;x", header=HEADER + ";Nova coluna")

        with pytest.raises(BDIFormatError, match="header not found"):
            read_bdi_table(content, SCHEMA)

    def test_missing_footer_fails(self):
        content = (PREAMBLE + HEADER + "\nABC;-;-;-;-;-\n").encode("utf-8-sig")

        with pytest.raises(BDIFormatError, match="truncated") as raised:
            read_bdi_table(content, SCHEMA)

        assert raised.value.value == "ABC;-;-;-;-;-"

    def test_trailing_blank_lines_after_footer_are_ignored(self):
        content = _file("ABC;-;-;-;-;-") + b"\n\n"

        assert len(read_bdi_table(content, SCHEMA)) == 1

    def test_row_with_wrong_field_count_fails_with_its_line(self):
        content = _file("ABC;-;-;-;-;-", "DEF;-;-;-;-")

        with pytest.raises(BDIFormatError, match="5 fields, expected 6") as raised:
            read_bdi_table(content, SCHEMA)

        # Preamble is 3 lines, header is line 4, so the second data row is line 6.
        assert raised.value.line == 6


class TestNoResult:
    def test_only_no_result_line_is_an_empty_typed_frame(self):
        df = read_bdi_table(_file("Nenhum resultado"), SCHEMA)

        assert df.empty
        assert list(df.columns) == ["symbol", "day", "quantity", "days", "price", "is_active"]
        assert df.dtypes.astype(str).tolist() == [
            "string", "datetime64[us]", "Int64", "Int64", "float64", "boolean",
        ]

    def test_no_result_mixed_with_rows_fails(self):
        content = _file("ABC;-;-;-;-;-", "Nenhum resultado")

        with pytest.raises(BDIFormatError, match="1 fields, expected 6"):
            read_bdi_table(content, SCHEMA)

    def test_no_data_rows_at_all_is_an_empty_frame(self):
        df = read_bdi_table(_file(), SCHEMA)

        assert df.empty
        assert len(df.columns) == 6


class TestValues:
    def test_dash_and_empty_are_null_in_every_kind(self):
        df = read_bdi_table(_file("-;-;-;-;-;-", ";;;;;"), SCHEMA)

        assert df.isna().all().all()

    def test_text_is_kept_exactly(self):
        df = read_bdi_table(_file("PETR   PN      N2 ;-;-;-;-;-"), SCHEMA)

        assert df["symbol"].iloc[0] == "PETR   PN      N2 "

    def test_text_that_looks_like_a_boolean_stays_text(self):
        df = read_bdi_table(_file("TRUE;-;-;-;-;-"), SCHEMA)

        assert df["symbol"].iloc[0] == "TRUE"

    def test_perpetual_date_is_a_real_date(self):
        df = read_bdi_table(_file("ABC;31/12/9999;-;-;-;-"), SCHEMA)

        assert df["day"].iloc[0] == np.datetime64("9999-12-31", "us")

    def test_boolean_is_case_insensitive(self):
        df = read_bdi_table(_file("A;-;-;-;-;True", "B;-;-;-;-;false", "C;-;-;-;-;TRUE"), SCHEMA)

        assert df["is_active"].tolist() == [True, False, True]

    def test_plain_digits_are_accepted_in_thousands_column(self):
        df = read_bdi_table(_file("ABC;-;-;999;-;-"), SCHEMA)

        assert df["days"].iloc[0] == 999

    @pytest.mark.parametrize(
        ("row", "column", "value"),
        [
            ("ABC;31/02/2026;-;-;-;-", "day", "31/02/2026"),
            ("ABC;2026-06-30;-;-;-;-", "day", "2026-06-30"),
            ("ABC;-;1.114;-;-;-", "quantity", "1.114"),
            ("ABC;-;1,5;-;-;-", "quantity", "1,5"),
            ("ABC;-;-;1,5;-;-", "days", "1,5"),
            ("ABC;-;-;11.14;-;-", "days", "11.14"),
            ("ABC;-;-;-;1.5;-", "price", "1.5"),
            ("ABC;-;-;-;1.000,5;-", "price", "1.000,5"),
            ("ABC;-;-;-;-;yes", "is_active", "yes"),
        ],
    )
    def test_invalid_value_fails_with_column_line_and_value(self, row, column, value):
        with pytest.raises(BDIFormatError, match="not a valid") as raised:
            read_bdi_table(_file("OK;-;-;-;-;-", row), SCHEMA)

        error = raised.value
        assert error.report == "DummyReport"
        assert error.column == column
        assert error.value == value
        assert error.line == 6


class TestBDIFormatError:
    def test_is_a_value_error(self):
        assert issubclass(BDIFormatError, ValueError)

    def test_with_trade_date_keeps_details_and_adds_date_to_message(self):
        error = BDIFormatError("DummyReport", "value is not a valid date",
                               column="day", line=7, value="x")

        dated = error.with_trade_date(date(2026, 11, 27))

        assert dated.trade_date == date(2026, 11, 27)
        assert (dated.report, dated.column, dated.line, dated.value) == (
            "DummyReport", "day", 7, "x",
        )
        assert "date=2026-11-27" in str(dated)
        assert "column=day" in str(dated)
