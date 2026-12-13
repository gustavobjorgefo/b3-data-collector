# Known data issues in the archive

Found by scanning the whole S3 archive on 2026-12-13 (b3-data-collector 0.4.1). These are
problems in the **stored data**, not in the parsers: the parsers read every archived file
correctly. One row per report (or feed) and date is published as CSV next to this file,
for consumers that build their own coverage lists:

| File | Rows | Content |
|---|---:|---|
| [`known_data_issues/bdi_no_result_weekdays.csv`](known_data_issues/bdi_no_result_weekdays.csv) | 1,427 | BDI files that say "Nenhum resultado" on a weekday that is not a national holiday |
| [`known_data_issues/ticks_low_volume.csv`](known_data_issues/ticks_low_volume.csv) | 10 (+2 reference days) | Ticks files with fewer than a quarter of the feed's median trades |
| [`known_data_issues/ticks_missing_days.csv`](known_data_issues/ticks_missing_days.csv) | 13 | Weekdays with no ticks file |
| [`known_data_issues/di_over_yearly_calendar.csv`](known_data_issues/di_over_yearly_calendar.csv) | 67 | Dates where the DIover history (1986–1999) differs from the national calendar |

**An empty BDI file means B3 answered "no result" when the file was collected. It does
not prove that there was no trading session.** Check the B3 trading calendar.

## BDI: "Nenhum resultado" on weekdays

1,427 files in 49 of the 63 catalog reports (holidays and weekends excluded). Their S3
write date (`LastModified`, UTC) splits them in two groups with no overlap:

| Origin (`origin` in the CSV) | Files | Reports | Written | Meaning |
|---|---:|---:|---|---|
| `recharge` | 1,218 | 45 | 2026-12-02/03, **30 to 157 days after the date** | Written by the manual recharge of 2026-12-03, run with the client from before PR #9, which archived any response over 10 bytes. B3 no longer served those dates and answered "Nenhum resultado"; that answer was stored. For 79 of the 85 dates involved, the tick-by-tick archive has millions of trades on the same day: there was a session. The other 6 (2026-08-20, 08-24, 08-28, 09-14, 09-16, 09-18) are the days without ticks below. |
| `recharge_to_confirm` | 1 | 1 | 2026-12-03 | `InstrumentsEquities` 2026-08-26, see below. |
| `daily_run` | 208 | 28 | 0 to 23 days after the date (156 of them the next day) | Written by the daily run before PR #9. Either the report had nothing that day or B3 had not published it yet; the file does not say which. Most are in the coffee reports (`CNLHarvestCoffeApprov` 49, `CNLValidLotsSettle` 42), `INDEXES` (19), `RepurchaseDealings` (12) and `SwapFlex` (11). |

Since PR #9 (0.3.0) the collector no longer archives "Nenhum resultado" and retries the
last five business days, so neither group grows. Nothing is deleted: `raw/` is immutable
and the bucket is versioned. Recovering the real data is stage R of the plan.

**`InstrumentsEquities` 2026-08-26, likely recharge, to confirm.** Written on 2026-12-03
(1,106 bytes), 99 days after the date. `InstrumentsDerivatives` and
`ConsolidatedTradesDerivatives` have data for 2026-08-26 collected at the time, and the
RV ticks have a normal day (3,694,239 trades), so there was a session. The likely cause is
that this ~16 MB file was not collected that day (the large reports had timeouts) and the
recharge stored the placeholder. Listed apart until someone confirms it.

### Per report

| Report | Recharge | Daily run | Total |
|---|---:|---:|---:|
| MarginScenarios | 83 | 5 | 88 |
| CNLHarvestCoffeApprov | 27 | 49 | 76 |
| CNLValidLotsSettle | 25 | 42 | 67 |
| OpenPositionsEquities | 61 | 1 | 62 |
| INDEXES | 25 | 19 | 44 |
| SwapFlex | 25 | 11 | 36 |
| InstrumentRegistration | 33 | 1 | 34 |
| FlexibleOptions | 26 | 5 | 31 |
| PreviaQuadrimestral | 26 | 5 | 31 |
| Custody | 25 | 5 | 30 |
| DailyAverageStocks | 25 | 5 | 30 |
| IbovespaStockBiggestHighs | 25 | 5 | 30 |
| IbovespaStockBiggestLow | 25 | 5 | 30 |
| StocksOperationSummary | 25 | 5 | 30 |
| ValidLotsSettle | 25 | 5 | 30 |
| ConsolidatedTradesEquities | 29 | 0 | 29 |
| HarvestCoffeApprov | 25 | 4 | 29 |
| Forward | 25 | 3 | 28 |
| COERegistration | 26 | 1 | 27 |
| OTCRegistrationCCP | 26 | 1 | 27 |
| OTCRegistrationWCCP | 26 | 1 | 27 |
| ProventionCreditVariable | 25 | 2 | 27 |
| BTBLendingOpenPosition | 26 | 0 | 26 |
| COEInventory | 26 | 0 | 26 |
| ConsolidatedTradesRVAfter | 26 | 0 | 26 |
| DerivativesOperation2 | 25 | 1 | 26 |
| InstrumentsEquities | 26 (1 to confirm) | 0 | 26 |
| OTCInventoryWCCP | 26 | 0 | 26 |
| OptionsPurshase | 25 | 1 | 26 |
| OptionsSelling | 25 | 1 | 26 |
| ConsolidatedTradesDerivatives | 25 | 0 | 25 |
| ConsolidatedTradesDerivativesAfter | 25 | 0 | 25 |
| DailyAverageDerivatives2 | 25 | 0 | 25 |
| DeadlineDepositSecurities | 25 | 0 | 25 |
| DerivativesMtM | 25 | 0 | 25 |
| EconomicIndicators | 25 | 0 | 25 |
| FugibleCustody | 25 | 0 | 25 |
| IOPV | 25 | 0 | 25 |
| InCash | 25 | 0 | 25 |
| InCashMarketBiggestHighs | 25 | 0 | 25 |
| InCashMarketBiggestLow | 25 | 0 | 25 |
| InstrumentsDerivatives | 25 | 0 | 25 |
| OTCInventoryCCP | 25 | 0 | 25 |
| SharesInvesVolum | 25 | 0 | 25 |
| RepurchaseDealings | 0 | 14 | 14 |
| DebenturesBusiness | 0 | 5 | 5 |
| HistoricalExchange | 0 | 4 | 4 |
| Stock | 0 | 2 | 2 |
| Trade | 1 | 0 | 1 |

## Ticks

No ticks Parquet comes from an empty response: every footer was read, and `row_count`
equals `source_txt_row_count` in all 259 files (RV 130, DERIV 129). The problems below
were already in the ZIP published by B3.

### Low-volume days

Files with fewer than a quarter of the feed's median trades (RV 3,688,079; DERIV
6,217,835). The first and last trade times tell a file cut during transfer (it would end
early) from one B3 published incomplete. **None ends early**: every file except 2026-10-29
has trades until 17:00–19:00, like a normal day. The holes are at the start or in the
middle of the session, and the number of symbols is far below normal.

| Feed | Date | Trades | Symbols | First – last regular trade | Pattern |
|---|---|---:|---:|---|---|
| RV | 2026-08-19 | 378,557 | 11,734 | 10:00 – 17:36 | `covers_session_sparse` |
| RV | 2026-08-25 | 174,332 | 7,893 | 10:01 – 18:21 | `covers_session_sparse` |
| RV | 2026-09-22 | 137,211 | 1,841 | 16:13 – 17:40 | `starts_late` |
| RV | 2026-09-29 | 161,625 | 861 | 13:56 – 19:21 | `starts_late` |
| RV | 2026-10-09 | 283,610 | 1,642 | 10:00 – 18:38 | `covers_session_sparse` |
| RV | 2026-10-27 | 312 | 35 | 10:00 – 18:04 | `near_empty` |
| RV | 2026-10-29 | 4 | 2 | 11:42 – 11:42 | `near_empty` |
| RV | 2026-11-05 | 316,769 | 5,472 | 10:00 – 19:06 | `covers_session_sparse` |
| DERIV | 2026-09-29 | 936,160 | 50 | 12:34 – 18:31 | `starts_late` |
| DERIV | 2026-10-09 | 1,412,061 | 30 | 13:45 – 18:31 | `starts_late` |
| *RV reference* | *2026-11-24* | *4,244,580* | *13,059* | *10:00 – 19:10* | — |
| *DERIV reference* | *2026-11-24* | *8,162,042* | *411* | *08:54 – 19:29* | — |

Patterns: `near_empty` under 1,000 trades; `starts_late` first regular trade more than one
hour after the reference day's; `covers_session_sparse` otherwise. The CSV also has the
trades per hour. For consumers: no bar of these days should be trusted, not even before a
given time, because the gaps are not at the end.

### Weekdays without a ticks file

RV: 2026-08-20, 08-24, 08-28, 09-14, 09-16, 09-18. DERIV: the same and 2026-08-11. They are
days the collector did not run; B3 keeps tick files only for about 20 sessions, so they
could not be downloaded later.

## DIover history: calendar before 2000

Added on 2026-12-13 with the yearly DIover archive. From 2000 to 2026 the history matches
the national calendar exactly. Before 2000, 57 weekdays have no row without being a
national holiday and 10 national holidays have a row; most are explained (holidays moved
to Mondays by Lei 7.320/1985, Holy Thursday, Christmas Eve, bank holidays of the economic
plans, elections) and 11 are not. These are not collection errors: the files are as B3
serves them. Details and the table of causes in
[`bdi/di_over_history.md`](bdi/di_over_history.md#calendar).

## How this was produced

- `scan_bdi_release` (parsers over every archived file of the three parsed reports):
  zero `BDIFormatError`.
- `scan_no_result_archive` (all 63 reports, no parser: files up to 16 KB checked for a line
  that is exactly `Nenhum resultado`; ticks footers via `read_tick_by_tick_metadata`).
- `ticks_low_volume_hours` (first/last trade and trades per hour of the low-volume days).

These scripts were run once for the 0.4.1 release and are not part of the package.
Holidays excluded: 2026-06-04, 09-07, 10-12, 11-02, 11-20 (national); the B3 calendar is
the reference for anything else.
