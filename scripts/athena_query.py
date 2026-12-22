"""
Run the SQL statements in a file against Athena and print each result as a table.

Uses the AWS CLI (no Python packages needed), so it picks up the same
credentials as every other command in this project.

Usage:
    python scripts/athena_query.py sql/checks.sql
    python scripts/athena_query.py sql/checks.sql --profile my-profile --region eu-north-1

Statements in the file are separated by ';'. Lines starting with '--' are comments.
"""

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run SQL statements from a file in Athena.")
    p.add_argument("file", help="path to a .sql file")
    p.add_argument("--profile", help="AWS CLI profile (default: the default credential chain)")
    p.add_argument("--region", help="AWS region (default: from the profile / AWS_REGION)")
    p.add_argument("--workgroup", default="drive-pipeline", help="Athena workgroup (default drive-pipeline)")
    p.add_argument("--database", default="drive_pipeline", help="catalog database (default drive_pipeline)")
    return p.parse_args()


def split_statements(sql_text: str) -> list[str]:
    """Drop comment lines, split on ';', and drop empty statements."""
    lines = [line for line in sql_text.splitlines() if not line.lstrip().startswith("--")]
    return [stmt.strip() for stmt in "\n".join(lines).split(";") if stmt.strip()]


def aws(args: argparse.Namespace, *command: str) -> dict:
    """Run one `aws athena ...` command and return its JSON output."""
    cmd = ["aws", "athena", *command, "--output", "json"]
    if args.profile:
        cmd += ["--profile", args.profile]
    if args.region:
        cmd += ["--region", args.region]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        sys.exit(f"aws CLI failed: {result.stderr.strip()}")
    return json.loads(result.stdout)


def run_query(args: argparse.Namespace, query: str) -> None:
    started = aws(args, "start-query-execution",
                  "--work-group", args.workgroup,
                  "--query-execution-context", f"Database={args.database}",
                  "--query-string", query)
    query_id = started["QueryExecutionId"]

    # Athena is asynchronous: poll until the query leaves QUEUED / RUNNING
    while True:
        execution = aws(args, "get-query-execution", "--query-execution-id", query_id)["QueryExecution"]
        state = execution["Status"]["State"]
        if state not in ("QUEUED", "RUNNING"):
            break
        time.sleep(1)

    if state != "SUCCEEDED":
        print(f"{state}: {execution['Status'].get('StateChangeReason', '')}")
        return

    # First row of the result set is the header. Cells can be missing (NULL).
    rows = aws(args, "get-query-results", "--query-execution-id", query_id)["ResultSet"]["Rows"]
    table = [[cell.get("VarCharValue", "NULL") for cell in row["Data"]] for row in rows]
    widths = [max(len(row[i]) for row in table) for i in range(len(table[0]))] if table else []
    for n, row in enumerate(table):
        print("  ".join(value.ljust(width) for value, width in zip(row, widths)))
        if n == 0:
            print("  ".join("-" * width for width in widths))

    stats = execution["Statistics"]
    print(f"scanned: {stats.get('DataScannedInBytes', 0):,} bytes | "
          f"engine time: {stats.get('EngineExecutionTimeInMillis', 0)} ms")


def main() -> None:
    args = parse_args()
    for query in split_statements(Path(args.file).read_text(encoding="utf-8")):
        print(f"\n>>> {query}\n")
        run_query(args, query)


if __name__ == "__main__":
    main()
