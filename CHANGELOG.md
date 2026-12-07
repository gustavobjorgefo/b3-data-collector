# Changelog

All notable changes to `b3-data-collector` are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/) (while below 1.0, a minor version may change
the public API).

Releases are git tags (`vX.Y.Z`). A published tag is never moved or recreated: a fix
after publication gets a new patch version.

## [Unreleased]

### Fixed

- `InstrumentsDerivatives` failed on any real file: the three day-count columns use `.` as a
  thousands separator (`1.114`) for long-dated contracts, which the parser read as a
  decimal. They are now a declared "integer with thousands" type.
- `InstrumentsDerivatives.maturity_date_target` was parsed as a date and always came out
  null; it is a number of points (`100000`) and is now an integer.
- Weekend and holiday files (`Nenhum resultado`) no longer produce a bogus row; they parse
  to an empty DataFrame with the report's columns and dtypes.

### Changed

- `InstrumentsDerivatives` and `InstrumentsEquities` are parsed by a strict, schema-driven
  reader (`bdi/parsers/_common.read_bdi_table`): the B3 header is compared column by column
  (names and order), the footer is mandatory, every row must have the exact field count,
  only `-` and empty become null, and a value that does not convert raises
  `BDIFormatError` instead of becoming null (`errors="coerce"` is gone).
- Dates of these reports are `datetime64[us]` (they hold `9999-12-31`, which `[ns]`
  cannot); `report_date` stays `datetime64[ns]`. Decimal columns are nullable `Float64`
  (`float64` before).
- `read_bdi_report` stops with `BDIFormatError` (date filled in) when a date's file fails
  those checks; only a missing file is still a warning.

### Added

- Parser for `ConsolidatedTradesDerivatives` (negócios consolidados do pregão): open, min,
  max, average and close, settlement and previous settlement, last bid and ask, trade and
  contract counts, financial volume, per instrument. Contract and units per contract type
  in `docs/bdi/consolidated_trades_derivatives.md`.
- `ReportSchema.footer` may be `None` (reports that end at the last row, with or without a
  final newline) and `ReportSchema.no_result_line` declares the empty-day marker per
  report. A header with no rows after it now fails.
- `BDIFormatError(ValueError)`, exported from `b3_data_collector.reader` and
  `b3_data_collector.bdi.parsers`, carrying report, date, column, line and value.
- Contract docs `docs/bdi/instruments_derivatives.md` and
  `docs/bdi/instruments_equities.md`: B3 header, glossary field and type of every column.
- Reduced real B3 fixtures under `tests/fixtures/bdi/`, kept byte-exact by
  `.gitattributes` (`-text`).

### Not added

- No parser for `DerivativesMtM`. The settlement price comes in
  `ConsolidatedTradesDerivatives`; `DerivativesMtM` only carries the mark-to-market of a
  handful of SCS series (4 rows on 2026-11-27: maturity, days, market rate, discount
  factor, market value) and no futures settlement.

## [0.3.0] - 2026-12-04

First tagged release.

> **BDI parsers are not ready for production use in this release.** The instrument
> registry parsers (`InstrumentsDerivatives`, `InstrumentsEquities`) still skip header
> lines blindly and turn invalid dates into nulls without warning. Pin `v0.4.0` or later
> for anything built from parsed BDI reports. Fetching raw BDI files with
> `fetch_bdi_report_file` is fine.

### Added

- `scripts/s3_inventory.py`: per BDI report and tick feed, the first and last archived
  date, file count, missing weekdays and size, from S3 listings only (`--csv`,
  `--list-missing`).
- Public reader API, exported from `b3_data_collector.reader`:
  - `fetch_tick_by_tick_file` and `fetch_bdi_report_file` write one date's object to a
    given path (atomic replace) and return a `FetchedFile` with the S3 key, S3 version
    id, SHA-256 and size;
  - `read_tick_by_tick_metadata` reads a ticks Parquet's provenance from its footer
    only, as a `TicksProvenance`;
  - `S3ObjectChangedError`, raised when an object is overwritten in the middle of the
    footer read.
- `read_bdi_report` adds a leading `report_date` column: the requested date, taken from
  the S3 key, as time-zone-naive `datetime64[ns]`.
- `CHANGELOG.md`.

### Changed

- The BDI daily run requests the last 5 business days up to yesterday instead of only
  yesterday. Dates already in S3 are skipped, so late publications and missed runs are
  collected by a later run, and weekends are never requested.
- A BDI response whose data section is the `Nenhum resultado` line is treated as
  unavailable and no longer archived. Such files archived before this release stay in
  S3.
- README: credentials are documented by variable name only, with why the `.env` file is
  not found when the collector is installed as a dependency, and how to install pinned
  to a tag.

### Permissions

- Reading needs only `s3:GetObject`. No reader function asks S3 for a specific object
  version, so `s3:GetObjectVersion` is not required.
- Only a missing object is reported as `FileNotFoundError`; credential, permission and
  network errors are raised as they are.
