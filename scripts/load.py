"""Land one batch of raw files into DuckDB, the way the pipeline would.

- CDC files are appended to raw.cdc_orders / raw.cdc_payments (like a Kafka sink).
  A column that appears in a new file (payments.gateway in batch 2) is added to the
  raw table, so schema drift reaches dbt instead of breaking the load.
- The customers export replaces raw.customers (each export is a full copy) and is
  also appended to raw.customers_exports, so customer history could be rebuilt.

Everything lands as VARCHAR. Types are applied in dbt staging, so a bad value
fails a test there instead of failing the load.

Loading the same batch twice is safe: rows from that file are deleted first.

Usage: python scripts/load.py --batch 1 [--db warehouse.duckdb]
"""

import argparse
from pathlib import Path

import duckdb

REPO = Path(__file__).resolve().parent.parent
DATA = REPO / "data"

CDC_TABLES = {"cdc_orders": "cdc_orders.csv", "cdc_payments": "cdc_payments.csv"}


def read_csv_sql(path: Path) -> str:
    # all_varchar: keep the raw text exactly as it arrived. Empty fields become NULL.
    return f"read_csv('{path.as_posix()}', header = true, all_varchar = true)"


def add_missing_columns(con, table: str, path: Path) -> list[str]:
    existing = {r[0] for r in con.sql(f"describe raw.{table}").fetchall()}
    incoming = [r[0] for r in con.sql(f"describe select * from {read_csv_sql(path)}").fetchall()]
    added = [c for c in incoming if c not in existing]
    for col in added:
        con.execute(f'alter table raw.{table} add column "{col}" varchar')
    return added


def append(con, table: str, path: Path) -> None:
    rel = path.relative_to(DATA).as_posix()
    con.execute(
        f"""
        create table if not exists raw.{table} as
        select *, ''::varchar as _source_file, now()::timestamp as _loaded_at
        from {read_csv_sql(path)} limit 0
        """
    )
    added = add_missing_columns(con, table, path)
    deleted = con.execute(f"delete from raw.{table} where _source_file = ?", [rel]).fetchone()[0]
    con.execute(
        f"""
        insert into raw.{table} by name
        select *, '{rel}' as _source_file, now()::timestamp as _loaded_at
        from {read_csv_sql(path)}
        """
    )
    rows = con.execute(f"select count(*) from raw.{table} where _source_file = ?", [rel]).fetchone()[0]
    notes = []
    if added:
        notes.append(f"new columns: {', '.join(added)}")
    if deleted:
        notes.append(f"replaced {deleted} rows from an earlier load")
    print(f"  raw.{table:<20} +{rows:>5} rows from {rel}" + (f"  ({'; '.join(notes)})" if notes else ""))


def replace_customers(con, path: Path) -> None:
    rel = path.relative_to(DATA).as_posix()
    con.execute(
        f"""
        create or replace table raw.customers as
        select *, '{rel}' as _source_file, now()::timestamp as _loaded_at
        from {read_csv_sql(path)}
        """
    )
    rows = con.execute("select count(*) from raw.customers").fetchone()[0]
    print(f"  raw.customers            ={rows:>5} rows from {rel} (full export, replaces previous)")
    append(con, "customers_exports", path)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--batch", type=int, required=True, choices=[1, 2])
    parser.add_argument("--db", default=str(REPO / "warehouse.duckdb"))
    args = parser.parse_args()

    batch_dir = DATA / f"batch_{args.batch}"
    print(f"Loading {batch_dir.name} into {Path(args.db).name}")
    with duckdb.connect(args.db) as con:
        con.execute("create schema if not exists raw")
        for table, file in CDC_TABLES.items():
            append(con, table, batch_dir / file)
        replace_customers(con, batch_dir / "customers.csv")


if __name__ == "__main__":
    main()
