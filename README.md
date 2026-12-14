# Jaffle Shop: CDC events to trusted revenue

A dbt project (DuckDB) that turns Debezium CDC events for `orders` and `payments`
and a daily `customers` export into current-state tables, customer history, and a
daily revenue mart for Finance.

**Result:** after both batches, the incremental build is identical to a full
refresh, and daily revenue matches Finance on 27 of 31 rows. The 4 rows that
differ are all on 13 Apr. They are explained by a 4-hour gap in the payments CDC
stream (see [Differences with Finance](#differences-with-finance)).

- [How to run](#how-to-run)
- [Project structure](#project-structure)
- [What I found in the data](#what-i-found-in-the-data)
- [Incremental approach](#incremental-approach)
- [Customers, history and PII](#customers-history-and-pii)
- [Tests](#tests)
- [Differences with Finance](#differences-with-finance)
- [Assumptions](#assumptions)
- [What I would add next](#what-i-would-add-next)

## How to run

Requires Python 3.11+.

```powershell
python -m venv .venv
.venv\Scripts\activate            # macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
python scripts/run_demo.py
```

`run_demo.py` does the whole exercise and writes everything to `outputs/`:

1. New `warehouse.duckdb`: load batch 1, `dbt build` → `outputs/batch_1/`
2. Load batch 2, `dbt build` (incremental) → `outputs/batch_2/`
3. Load batch 2 again, `dbt build` (a replayed batch must change nothing) → `outputs/batch_2_replayed/`
4. New `full_refresh.duckdb`: load both batches, `dbt build --full-refresh` → `outputs/full_refresh/`
5. Compare both warehouses table by table → `outputs/incremental_vs_full_refresh.md`

Each build folder has the full `dbt_build.log`, a `test_results.md` summary, and
(for batches 1 and 2) the revenue mart and the Finance reconciliation as CSV.

To run the steps by hand:

```powershell
$env:DBT_PROFILES_DIR = "."
$env:DBT_PII_HASH_SALT = "<any secret>"    # required: salt for PII hashing
python scripts/load.py --batch 1
dbt build
python scripts/load.py --batch 2
dbt build
```

`dbt build` exits with code 1 after each batch. That is expected: the Finance
reconciliation test fails on the rows explained below.

Versions used: dbt-core 1.12.8, dbt-duckdb 1.11.1, DuckDB 2.0.1.

## Project structure

```
scripts/
  load.py                     lands one batch into raw.* (append CDC, replace customers)
  run_demo.py                 end-to-end run + incremental vs full-refresh comparison
models/
  staging/                    views: type, rename, dedupe events, hash PII
    stg_cdc__orders.sql
    stg_cdc__payments.sql
    stg_app__customers.sql
  core/                       the trusted current state
    orders.sql                incremental, one row per order
    payments.sql              incremental, one row per payment
    customers.sql             current customers (from the snapshot)
    customers_history.sql     SCD2 view over the snapshot
    _core_unit_tests.yml      unit tests for the CDC logic
  pii/
    customers_pii.sql         the only model with raw PII, in its own schema
  marts/finance/
    fct_daily_revenue.sql     Finance's daily revenue (contract enforced)
    revenue_vs_finance.sql    our numbers next to Finance's, with differences
snapshots/customers_snapshot.yml
macros/
  cdc_current_state.sql       shared CDC → current-state logic
  hash_pii.sql                salted SHA-256
  generate_schema_name.sql
seeds/finance_daily_revenue.csv
tests/                        singular tests + generic not_negative
```

Why this shape:

- **raw → staging → core → marts.** Each layer has one job. `raw` holds the data
  exactly as it landed, all text, so a bad value fails a test instead of the load.
  `staging` types, renames and removes redelivered events. `core` holds the
  current state other teams can trust. `marts/finance` applies Finance's business
  rules. Each layer has its own schema: `staging`, `core`, `pii`, `finance`,
  `snapshots`, `reference` (seeds) and `audit` (stored test failures).
- **One macro for both CDC tables.** `orders` and `payments` need exactly the same
  logic, so it lives in `macros/cdc_current_state.sql`. Each model is just a config
  block and one macro call. A fix lands in both tables at once.
- **Staging views, core tables.** Staging is cheap to recompute and always reflects
  raw. Core is where the incremental work happens.
- **The mart is a plain table, rebuilt every run.** A late event changes revenue
  for past dates (a return two days later removes an order). Rebuilding the whole
  mart from the current state is simple and always correct at this size.

## What I found in the data

These shaped most of the design. Counts are after removing duplicates.

| What's in the data | Evidence | What breaks if it's ignored | Handled by |
| --- | --- | --- | --- |
| Kafka redelivers events | 241 order and 123 payment event_ids land twice, with identical content. Batch 2 orders restart at offset 3802, replaying 60 events from batch 1 | Double counting | Staging keeps one row per `event_id` |
| Events arrive out of order | 94 order and 106 payment events land after a later change to the same row | Taking the last event to arrive gets 29 of 31 revenue rows wrong | Latest state = highest LSN per key |
| Deletes have earlier timestamps than the update before them | All 13 order deletes have a lower `source_ts` than the previous update, but a higher LSN | Ordering by `source_ts` or `updated_at` brings deleted orders back | Order by LSN only |
| LSN is ordered only within one row | LSN grows with the record id, not with time. A global `max(lsn)` watermark would skip 1,594 batch-2 order events | Silent data loss | Watermark on `ingested_at`; LSN only compared within a key |
| Late events | Events land up to 59 h after they happened. 24 order and 14 payment events in batch 2 happened before batch 1's last event. For 10 orders and 5 payments, *every* new batch-2 event is older than what batch 1 already holds | A `source_ts` watermark drops them. A blind overwrite rolls those 15 rows back to an older state | `ingested_at` watermark + the existing row competes on LSN |
| Schema drift | `payments.gateway` appears in batch 2. 15 late events in batch 2 still have it empty. `apple_pay` is new in batch 2 | Load or model fails; new method rejected | Loader adds the column; `on_schema_change: append_new_columns`; warn-level accepted values |
| Orders for unknown customers | Orders 400, 1300, 2200 belong to customers 900–902, who are in no export | An inner join drops them: 3 more mismatches with Finance | Left join, unknown customer ≠ test customer |
| Negative payment | Payment 2186: −3,900 cents, apple_pay, status success (Finance counts it) | — | Kept; warn-level `not_negative` test |
| Orders paid with several methods | 412 orders have successful payments with 2+ methods | Summing `order_count` across methods over-counts orders | Documented on the mart |
| Customer changes | 15 customers changed email between exports; `updated_at` is bumped each time | — | Snapshot with `timestamp` strategy |
| Missing payment events | No payment events at all between 10:00 and 14:00 UTC on 13 Apr | Revenue too low for 13 Apr | Can't be fixed in dbt; flagged by two tests (below) |

Smaller things: 3 zero-amount payments from the original jaffle_shop data,
7 test customers with 40 orders, and 4 orders created before their customer's
`created_at`.

## Incremental approach

`orders` and `payments` are configured like this:

```sql
{{ config(
    materialized = 'incremental',
    unique_key = 'order_id',
    incremental_strategy = 'delete+insert',
    on_schema_change = 'append_new_columns'
) }}
{{ cdc_current_state(ref('stg_cdc__orders'), 'order_id') }}
```

What the macro does on an incremental run:

1. **Pick new events.** Rows from staging whose `ingested_at` is after the
   table's high-water mark (`max(cdc_ingested_at)`) minus a 6-hour lookback
   (`var('cdc_lookback_hours')`). Re-reading a few hours is free because step 3
   makes it harmless; it protects against a loader that commits slightly out of order.
2. **Add the current rows for those keys.** `union all by name` the rows already
   in `{{ this }}` for every key touched by a new event.
3. **Keep the highest LSN per key.** A late event that is older than what we hold
   loses to the existing row, so nothing rolls back. Ties are the same event, so
   the result doesn't depend on which copy wins.
4. **Replace by key.** `delete+insert` swaps the old rows for the winners.
   `merge` would work too, but the model already computes the whole final row,
   so a plain replace is simpler.

On a full refresh, steps 1 and 2 are skipped and step 3 runs over all events.
That is why both paths give the same answer.

**Deleted rows are kept as tombstones** (`is_deleted = true`, attributes NULL).
If a delete removed the row, a stale update arriving later would have nothing to
lose against and would recreate it. Models that need live rows filter on
`not is_deleted`.

**New columns.** Staging passes through any column it doesn't know yet
(`* exclude (...)`). `union all by name` lets it flow into the candidate rows, and
`on_schema_change: append_new_columns` adds it to the table on the first run that
sees it. Payments last changed before the column existed keep `gateway = NULL`
(2,074 of 3,633). I chose `append_new_columns` over `sync_all_columns` so that a
column dropped at the source never deletes history here.

**Proof** (`outputs/incremental_vs_full_refresh.md`): after batch 1 → batch 2 →
batch 2 replayed, `core.orders`, `core.payments`, `core.customers`,
`finance.fct_daily_revenue` and `finance.revenue_vs_finance` are identical to a
from-scratch `--full-refresh` build: 0 rows differ in either direction. The unit
tests prove the same rules on small cases. As a check on the checks: switching
the macro to order by `ingested_at` instead of LSN makes both CDC unit tests fail.

### What could break it

- **An event lands more than 6 hours behind the high-water mark.** Example: a
  backfill that keeps the original `ingested_at`. Such an event is skipped forever.
  Fix: use the warehouse's own load time (`_loaded_at`) or Kafka offsets per
  partition as the watermark, and run a scheduled full refresh to catch drift.
- **LSNs reset.** They only grow within one Postgres cluster. A restore from
  backup or a move to a new cluster starts lower, and every new change would lose
  to the old rows. Fix: alert when many new events are older than the rows they
  meet, and add a source "epoch" to the ordering.
- **A Debezium re-snapshot after downtime** emits `r` events for rows that exist,
  but nothing for rows deleted while it was down. Those rows would stay alive here.
  Fix: after a snapshot, mark keys it didn't return as deleted.
- **Schema changes other than additions.** A renamed column appears as a new
  column, and the old one stays NULL from then on. A type change fails the cast in
  staging (good: loud). New columns stay text until typed in staging.
- **TOAST columns.** With `REPLICA IDENTITY DEFAULT`, Debezium sends a placeholder
  for unchanged large text values. Updates would overwrite real values. Not an
  issue for these tables.
- **Truncates** (`op = 't'`) are not handled. The `accepted_values` test on `op`
  would fail loudly.
- **Cost.** Staging deduplicates over all raw events on every run. That's fine
  here; in production I would partition raw by ingestion date and filter it first.
- **Customers.** The `timestamp` snapshot relies on `updated_at` being bumped. A
  change without it is missed, and only the last change of a day is ever seen.

## Customers, history and PII

- **History:** `snapshots/customers_snapshot.yml` uses `strategy: timestamp` on
  `updated_at`, so `valid_from` is the real change time (e.g. customer 97's email
  changed 12 Apr 17:00), not the time the export was loaded.
  `hard_deletes: new_record` closes customers who disappear from an export.
  `core.customers_history` exposes `valid_from` / `valid_to` / `is_current`.
  `core.customers` is the current version.
- **Snapshots can't be rebuilt**, so the loader also appends every export to
  `raw.customers_exports`. History could be rebuilt from there if the snapshot
  were lost.
- **PII:**
  - Staging replaces email and phone with a salted SHA-256 of the normalised value
    (`macros/hash_pii.sql`), and drops names. Hashes still let analysts count
    people and match records.
  - The salt comes from `DBT_PII_HASH_SALT` and is never committed. The build fails
    without it.
  - The snapshot is built on the hashed model, so history never multiplies copies
    of PII.
  - Raw values exist only in `pii.customers_pii`, tagged `meta: {pii: true}`. On a
    warehouse with GRANT, its `grants` config limits it to `var('pii_readers')`.
    DuckDB has no GRANT, so this is skipped here. On BigQuery I'd add policy tags,
    on Snowflake masking policies.
  - Test failures are stored in `audit`, except for PII models
    (`store_failures: false`), so tests never copy PII.
  - To serve a deletion request: delete the customer at the source and in
    `raw.customers_exports`, then rebuild `customers_pii`.
  - Salted hashing is pseudonymisation, not anonymisation. Whoever holds the salt
    can re-identify people, so the hashes are still personal data under GDPR.
    The compiled SQL in `target/` contains the salt, and `target/` is git-ignored.

## Tests

Run as part of `dbt build`. Severity follows one rule: **error** if it means our
transformation is wrong, **warn** if it describes the source data. That way a
known source problem doesn't block Finance's numbers.

| Test | Severity | Why |
| --- | --- | --- |
| Unique / not null on every key; unique `(key, lsn)` in staging | error | One row per record; "highest LSN wins" must be unambiguous |
| `accepted_values` on `op` and statuses | error | An unknown operation (e.g. truncate) or status means the logic is incomplete |
| Unit tests (`models/core/_core_unit_tests.yml`) | error | Out-of-order events, deletes with earlier timestamps, stale late events in an incremental run, redelivered events |
| Contract on `fct_daily_revenue` | error | Finance's table keeps its columns and types |
| `assert_daily_revenue_matches_finance` | error | Our revenue must equal Finance's for 10–16 Apr |
| `assert_cdc_payments_stream_not_silent` | warn | An hour with new orders but no payment events means the payments connector stopped |
| `assert_fulfilled_orders_have_a_payment` | warn | Shipped or completed orders with no payment |
| `relationships` orders → customers, payments → orders | warn | Unknown customers 900–902; payment events can land before their order's |
| `not_negative` on `amount_cents` | warn | Payment 2186 is negative |
| `accepted_values` on `payment_method` | warn | A new method is valid but Finance should know |
| Source freshness on `ingested_at` | warn 6 h / error 24 h | Run with `dbt source freshness` (it would fail on 2018 data) |

Results (`outputs/*/test_results.md`):

| | Batch 1 | Batch 2 |
| --- | --- | --- |
| Pass (models, seed, snapshot, tests) | 77 | 77 |
| Warn | 4 | 4 |
| Fail | 1: reconciliation, 31 rows | 1: reconciliation, 4 rows |

After batch 1 every Finance row differs, which is expected: batch 1 stops at
13 Apr. 14–16 Apr haven't happened yet, and returns for 10–12 Apr haven't arrived.
The 3 payments → orders warnings in batch 1 are resolved once batch 2 brings the
missing order events.

## Differences with Finance

After batch 2, `finance.revenue_vs_finance` has 31 rows. 27 match exactly; these differ:

| order_date | payment_method | our orders | Finance orders | our amount | Finance amount | difference |
| --- | --- | --- | --- | --- | --- | --- |
| 2018-04-13 | bank_transfer | 42 | 52 | 1,461.00 | 1,592.00 | −131.00 |
| 2018-04-13 | coupon | 48 | 57 | 805.00 | 944.00 | −139.00 |
| 2018-04-13 | credit_card | 240 | 279 | 7,862.00 | 9,086.00 | −1,224.00 |
| 2018-04-13 | gift_card | 30 | 40 | 1,059.00 | 1,324.00 | −265.00 |
| **total** | | **−68** | | | | **−1,759.00** |

**Most likely cause: the payments CDC connector captured nothing from 10:00 to
14:00 UTC on 13 Apr.**

- There are no payment events with `source_ts` in those four hours, while 13–19
  new orders were created each hour.
- All 66 orders created in that window have no payment at all in the warehouse,
  though every one of them was shipped or completed. These are exactly the 66 rows
  of `assert_fulfilled_orders_have_a_payment`, and outside the window every
  fulfilled order has a payment.
- 83 payment ids between 1659 and 2153 never appear in any event.
- Payment `event_id`s have no gaps. So the events were never produced, rather
  than lost in Kafka or by the loader. That points at the connector (for example
  a restart from a later position, or a recreated replication slot), not at our
  pipeline.
- The 68 missing order/method rows come from those 66 orders, some paid with two
  methods.

Every other date matches exactly. That includes the cases that would have
differed with a naive approach: deleted orders, late returns, out-of-order
updates, orders of unknown customers, and the negative payment.

**Fix at the source:** trigger a Debezium incremental snapshot of `payments` for
the affected ids. Those events land like any other, and the LSN-based merge
absorbs them with no change to the models. `assert_cdc_payments_stream_not_silent`
would have raised this on 13 Apr itself.

## Assumptions

- Current state = the event with the highest LSN for a record. `lsn` is
  documented as "higher = later", and it disagrees with `source_ts` for deletes.
- Snapshot reads (`r`) are treated like inserts.
- Deleted records stay in `core.orders` / `core.payments` with `is_deleted = true`.
  "One row per record" counts them; consumers filter on `not is_deleted`.
- A customer missing from the export is not a test customer. Finance's numbers
  confirm this.
- Test-customer status comes from the current export, not from the order's date.
  `is_test` never changed here.
- The negative payment (2186) is kept, because Finance includes it.
- `amount` is converted to dollars with exact decimal arithmetic (`cents * 0.01`
  as `decimal(18,2)`), never floats.
- Finance's file is a seed (`seeds/finance_daily_revenue.csv`, copied from `data/`).

## What I would add next

1. **Backfill the 13 Apr gap** with a Debezium incremental snapshot, then re-run
   the reconciliation.
2. **Alerting on the warn tests**, e.g. Elementary or a Slack hook on
   `run_results.json`, plus volume-anomaly tests per stream.
3. **A watermark on load time** (`_loaded_at` or Kafka offsets) instead of
   `ingested_at`, and a weekly scheduled full refresh compared with the
   incremental tables, as in `run_demo.py`.
4. **CI**: `dbt build --select state:modified+` against a copy of production, with
   the incremental-vs-full-refresh comparison as a gate.
5. **Rebuild customer history from `raw.customers_exports`** in a model, so it
   doesn't depend on snapshot state, and capture customers through CDC rather
   than daily exports, so no change is missed.
6. **Real access control for PII** on BigQuery or Snowflake (policy tags or
   masking policies), and a documented deletion runbook.
7. **Exposures and a semantic layer metric** for Finance's revenue, so the
   definition lives in one place.
8. **Partitioning and clustering** of raw and core tables by ingestion date and
   key once volumes grow.
