# tests/scripts/test_s3_inventory.py

"""
Unit tests for scripts/s3_inventory.py, against a moto bucket.

Covers the key-to-date parsing per source kind, the missing-weekday
count, and that sources with no file still produce a row.
"""

from __future__ import annotations

import importlib.util
import sys
from datetime import date
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

from b3_data_collector.bdi._catalog import CATALOG

SCRIPT_PATH = Path(__file__).resolve().parents[2] / "scripts" / "s3_inventory.py"
BUCKET = "test-bucket"


def _load_script():
    # scripts/ is not a package; loaded by path so the test needs no
    # pythonpath or import-sorting configuration of its own.
    spec = importlib.util.spec_from_file_location("s3_inventory", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses resolve annotations via sys.modules
    spec.loader.exec_module(module)
    return module


s3_inventory = _load_script()
PREFIX = "b3/bdi/reports/derivativos/ConsolidatedTradesDerivatives/"


@pytest.fixture
def s3_client():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=BUCKET)
        yield client


def _source(name: str) -> s3_inventory.InventorySource:
    return next(source for source in s3_inventory.build_sources() if source.name == name)


class TestBuildSources:
    def test_one_source_per_report_plus_four_tick_sources(self):
        sources = s3_inventory.build_sources()

        assert len(sources) == len(CATALOG) + 4
        assert [source.name for source in sources[-4:]] == [
            "rv_zip", "rv_ticks", "deriv_zip", "deriv_ticks",
        ]

    def test_bdi_prefix_matches_uploader_layout(self):
        assert _source("ConsolidatedTradesDerivatives").prefix == PREFIX


class TestInventorySource:
    def test_dates_size_and_missing_weekdays(self, s3_client):
        # Fri 2026-07-03 and Tue 2026-07-07 present; Mon 2026-07-06 missing.
        for day, body in (("2026-07-03", b"abc"), ("2026-07-07", b"de")):
            s3_client.put_object(
                Bucket=BUCKET, Key=f"{PREFIX}year=2026/{day}.csv", Body=body
            )

        row = s3_inventory.inventory_source(
            s3_client, BUCKET, _source("ConsolidatedTradesDerivatives")
        )

        assert row.dates == (date(2026, 7, 3), date(2026, 7, 7))
        assert row.total_bytes == 5
        assert row.missing_dates == (date(2026, 7, 6),)
        assert row.ignored_keys == 0

    def test_unrecognized_keys_are_counted_not_dated(self, s3_client):
        s3_client.put_object(Bucket=BUCKET, Key=f"{PREFIX}year=2026/notes.txt", Body=b"x")

        row = s3_inventory.inventory_source(
            s3_client, BUCKET, _source("ConsolidatedTradesDerivatives")
        )

        assert row.dates == ()
        assert row.total_bytes == 0
        assert row.ignored_keys == 1

    def test_rv_zip_name_is_parsed_from_feed_template(self, s3_client):
        s3_client.put_object(
            Bucket=BUCKET, Key="b3/bdi/tick_by_tick_rv/20260630_NEGOCIOSAVISTA.zip", Body=b"z"
        )

        row = s3_inventory.inventory_source(s3_client, BUCKET, _source("rv_zip"))

        assert row.dates == (date(2026, 6, 30),)

    def test_deriv_ticks_parquet_is_parsed(self, s3_client):
        s3_client.put_object(
            Bucket=BUCKET,
            Key="b3/tick_by_tick/deriv/ticks/year=2026/2026-06-30.parquet",
            Body=b"p",
        )

        row = s3_inventory.inventory_source(s3_client, BUCKET, _source("deriv_ticks"))

        assert row.dates == (date(2026, 6, 30),)


class TestInventoryToFrame:
    def test_empty_source_still_has_a_row(self, s3_client):
        sources = [_source("OpenPositionsEquities"), _source("MarginScenarios")]

        table = s3_inventory.inventory_to_frame(
            s3_inventory.build_inventory(s3_client, BUCKET, sources)
        )

        assert list(table["name"]) == ["OpenPositionsEquities", "MarginScenarios"]
        assert list(table["files"]) == [0, 0]
        assert table["first_date"].isna().all()
        assert list(table["missing_business_days"]) == [0, 0]

    def test_columns(self, s3_client):
        table = s3_inventory.inventory_to_frame(
            s3_inventory.build_inventory(s3_client, BUCKET, [_source("DIover")])
        )

        assert list(table.columns) == [
            "section", "name", "first_date", "last_date", "files",
            "missing_business_days", "total_mb", "ignored_keys",
        ]
