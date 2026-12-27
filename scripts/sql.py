"""Run a SQL statement on the Databricks SQL warehouse and print the rows.

Usage: python scripts/sql.py "SELECT 1"   (reads the CLI profile from ~/.databrickscfg)
"""

import json
import os
import subprocess
import sys
import time

WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID", "b15d3d6f837ba428")
CLI = os.environ.get(
    "DATABRICKS_CLI_PATH",
    os.path.expanduser("~/.vscode/extensions/databricks.databricks-3.4.1-darwin-x64/bin/databricks"),
)


def _api(method: str, path: str, body=None):
    cmd = [CLI, "api", method, path, "-o", "json"]
    if body is not None:
        cmd += ["--json", json.dumps(body)]
    out = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
    return json.loads(out) if out.strip() else {}


def run_sql(sql: str, wait_timeout: str = "50s"):
    resp = _api(
        "post",
        "/api/2.0/sql/statements",
        {
            "warehouse_id": WAREHOUSE_ID,
            "statement": sql,
            "wait_timeout": wait_timeout,
            "format": "JSON_ARRAY",
            "disposition": "INLINE",
        },
    )
    while resp.get("status", {}).get("state") in ("PENDING", "RUNNING"):
        time.sleep(2)
        resp = _api("get", f"/api/2.0/sql/statements/{resp['statement_id']}")
    state = resp.get("status", {}).get("state")
    if state != "SUCCEEDED":
        err = resp.get("status", {}).get("error", {})
        raise RuntimeError(f"SQL failed ({state}): {err.get('message') or err}\n{sql}")
    result = resp.get("result", {})
    columns = [c["name"] for c in resp.get("manifest", {}).get("schema", {}).get("columns", [])]
    rows = result.get("data_array") or []
    return columns, rows


def main():
    columns, rows = run_sql(sys.argv[1])
    print("\t".join(columns))
    for row in rows:
        print("\t".join("" if v is None else str(v) for v in row))


if __name__ == "__main__":
    main()
