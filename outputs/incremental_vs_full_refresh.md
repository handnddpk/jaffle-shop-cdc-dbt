# Incremental build vs full refresh

`warehouse.duckdb` was built incrementally (batch 1, then batch 2, then batch 2 replayed).
`full_refresh.duckdb` was built once with `--full-refresh` from both batches.
Rows are compared by column name with `EXCEPT ALL` in both directions.

| table | rows (incremental) | rows (full refresh) | same columns | only in incremental | only in full refresh | equal |
| --- | --- | --- | --- | --- | --- | --- |
| `core.orders` | 3055 | 3055 | yes | 0 | 0 | yes |
| `core.payments` | 3633 | 3633 | yes | 0 | 0 | yes |
| `core.customers` | 500 | 500 | yes | 0 | 0 | yes |
| `finance.fct_daily_revenue` | 120 | 120 | yes | 0 | 0 | yes |
| `finance.revenue_vs_finance` | 31 | 31 | yes | 0 | 0 | yes |

**Result: all tables are identical.**

Column order differs in `core.payments`: `on_schema_change` appends `gateway` at the end
of the incremental table, while a full refresh puts it where staging selects it.
Comparing by column name ignores that, as a consumer selecting by name would.

`core.customers_history` is not compared on purpose: the full-refresh warehouse only
ever saw the latest customers export, so it cannot know earlier versions. That is
why the loader also archives every export in `raw.customers_exports`.
