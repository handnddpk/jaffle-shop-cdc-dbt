"""Run the whole exercise end to end and save what it prints to outputs/.

1. New warehouse.duckdb: load batch 1, dbt build.
2. Load batch 2, dbt build (incremental run).
3. Load batch 2 again and rebuild (a replayed batch must change nothing).
4. New full_refresh.duckdb: load batches 1 and 2, dbt build --full-refresh.
5. Compare the two warehouses table by table.

Usage: python scripts/run_demo.py
"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb

REPO = Path(__file__).resolve().parent.parent
OUT = REPO / "outputs"
PYTHON = sys.executable
DBT = str(Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt"))

INCREMENTAL_DB = REPO / "warehouse.duckdb"
FULL_DB = REPO / "full_refresh.duckdb"

# Tables that must be identical whether built incrementally or from scratch.
COMPARED_TABLES = [
    "core.orders",
    "core.payments",
    "core.customers",
    "finance.fct_daily_revenue",
    "finance.revenue_vs_finance",
]

ENV = {
    **os.environ,
    "DBT_PROFILES_DIR": str(REPO),
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
}
if "DBT_PII_HASH_SALT" not in ENV:
    # Demo only. In production the salt comes from a secret manager.
    ENV["DBT_PII_HASH_SALT"] = "demo-salt-not-for-production"
    print("DBT_PII_HASH_SALT not set: using a demo salt.")


def run(cmd: list[str], log: Path | None = None) -> int:
    print(f"\n$ {' '.join(Path(c).name if i == 0 else c for i, c in enumerate(cmd))}")
    result = subprocess.run(cmd, cwd=REPO, env=ENV, capture_output=True, text=True, encoding="utf-8")
    output = result.stdout + result.stderr
    if log:
        log.parent.mkdir(parents=True, exist_ok=True)
        log.write_text(output, encoding="utf-8")
        print(f"  exit code {result.returncode}, log saved to {log.relative_to(REPO)}")
        tail = [line for line in output.splitlines() if line.strip()][-1:]
        print("  " + "\n  ".join(tail))
    else:
        print(output.rstrip())
    return result.returncode


def load(batch: int, db: Path) -> None:
    run([PYTHON, "scripts/load.py", "--batch", str(batch), "--db", str(db)])


def dbt_build(target: str, out_dir: Path, full_refresh: bool = False) -> None:
    cmd = [DBT, "--no-use-colors", "build", "--target", target]
    if full_refresh:
        cmd.append("--full-refresh")
    run(cmd, out_dir / "dbt_build.log")
    summarise_run_results(out_dir / "test_results.md")


def summarise_run_results(path: Path) -> None:
    results = json.loads((REPO / "target" / "run_results.json").read_text(encoding="utf-8"))["results"]
    counts: dict[str, int] = {}
    for r in results:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    lines = ["# dbt build results", "", "| status | count |", "| --- | --- |"]
    lines += [f"| {k} | {v} |" for k, v in sorted(counts.items())]
    flagged = [r for r in results if r["status"] in ("warn", "fail", "error")]
    if flagged:
        lines += ["", "## Tests that warned or failed", "", "| status | rows | test |", "| --- | --- | --- |"]
        for r in sorted(flagged, key=lambda r: (r["status"], r["unique_id"])):
            lines.append(f"| {r['status']} | {r.get('failures')} | `{r['unique_id'].split('.')[2]}` |")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def export_marts(db: Path, out_dir: Path) -> None:
    with duckdb.connect(str(db), read_only=True) as con:
        for table in ("finance.fct_daily_revenue", "finance.revenue_vs_finance"):
            target = out_dir / f"{table.split('.')[1]}.csv"
            con.execute(
                f"copy (select * from {table} order by all) to '{target.as_posix()}' (header, delimiter ',')"
            )
    print(f"  exported marts to {out_dir.relative_to(REPO)}")


def compare_warehouses() -> str:
    lines = [
        "# Incremental build vs full refresh",
        "",
        "`warehouse.duckdb` was built incrementally (batch 1, then batch 2, then batch 2 replayed).",
        "`full_refresh.duckdb` was built once with `--full-refresh` from both batches.",
        "Rows are compared by column name with `EXCEPT ALL` in both directions.",
        "",
        "| table | rows (incremental) | rows (full refresh) | same columns | only in incremental | only in full refresh | equal |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    all_equal = True
    with duckdb.connect(str(INCREMENTAL_DB), read_only=True) as con:
        con.execute(f"attach '{FULL_DB.as_posix()}' as full_refresh (read_only)")
        for table in COMPARED_TABLES:
            schema, name = table.split(".")
            inc_cols = [r[0] for r in con.execute(f"select column_name from information_schema.columns where table_catalog = 'warehouse' and table_schema = '{schema}' and table_name = '{name}'").fetchall()]
            full_cols = [r[0] for r in con.execute(f"select column_name from information_schema.columns where table_catalog = 'full_refresh' and table_schema = '{schema}' and table_name = '{name}'").fetchall()]
            same_cols = sorted(inc_cols) == sorted(full_cols)
            cols = ", ".join(f'"{c}"' for c in sorted(inc_cols))
            inc_rows = con.execute(f"select count(*) from warehouse.{table}").fetchone()[0]
            full_rows = con.execute(f"select count(*) from full_refresh.{table}").fetchone()[0]
            only_inc = con.execute(f"select count(*) from (select {cols} from warehouse.{table} except all select {cols} from full_refresh.{table})").fetchone()[0]
            only_full = con.execute(f"select count(*) from (select {cols} from full_refresh.{table} except all select {cols} from warehouse.{table})").fetchone()[0]
            equal = same_cols and only_inc == 0 and only_full == 0 and inc_rows == full_rows
            all_equal &= equal
            lines.append(f"| `{table}` | {inc_rows} | {full_rows} | {'yes' if same_cols else 'NO'} | {only_inc} | {only_full} | {'yes' if equal else 'NO'} |")
    lines += ["", f"**Result: {'all tables are identical.' if all_equal else 'DIFFERENCES FOUND.'}**", ""]
    lines += [
        "Column order differs in `core.payments`: `on_schema_change` appends `gateway` at the end",
        "of the incremental table, while a full refresh puts it where staging selects it.",
        "Comparing by column name ignores that, as a consumer selecting by name would.",
        "",
        "`core.customers_history` is not compared on purpose: the full-refresh warehouse only",
        "ever saw the latest customers export, so it cannot know earlier versions. That is",
        "why the loader also archives every export in `raw.customers_exports`.",
    ]
    return "\n".join(lines) + "\n"


def main() -> None:
    for db in (INCREMENTAL_DB, FULL_DB):
        db.unlink(missing_ok=True)
        Path(f"{db}.wal").unlink(missing_ok=True)
    shutil.rmtree(OUT, ignore_errors=True)
    OUT.mkdir()

    print("\n=== 1. Batch 1 ===")
    load(1, INCREMENTAL_DB)
    dbt_build("dev", OUT / "batch_1")
    export_marts(INCREMENTAL_DB, OUT / "batch_1")

    print("\n=== 2. Batch 2 (incremental) ===")
    load(2, INCREMENTAL_DB)
    dbt_build("dev", OUT / "batch_2")
    export_marts(INCREMENTAL_DB, OUT / "batch_2")

    print("\n=== 3. Batch 2 replayed (must change nothing) ===")
    load(2, INCREMENTAL_DB)
    dbt_build("dev", OUT / "batch_2_replayed")

    print("\n=== 4. Full refresh on all data, in a separate warehouse ===")
    load(1, FULL_DB)
    load(2, FULL_DB)
    dbt_build("full", OUT / "full_refresh", full_refresh=True)

    print("\n=== 5. Compare ===")
    report = compare_warehouses()
    (OUT / "incremental_vs_full_refresh.md").write_text(report, encoding="utf-8")
    print(report)


if __name__ == "__main__":
    main()
