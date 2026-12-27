"""Lab run settings read from a local `.env` file (gitignored) with environment-variable fallback.

`.env` at the repository root sets e.g.:

    LAB_CATALOG=<catalog>
    LAB_SCHEMA=<schema>
    LAB_PREFIX=stock_lab_dq
    DATABRICKS_WAREHOUSE_ID=...
"""

import os

ROOT = os.path.dirname(os.path.abspath(__file__))
ENV_FILE = os.path.join(ROOT, ".env")


def _parse_env_file(path):
    values = {}
    if not os.path.isfile(path):
        return values
    with open(path) as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def load():
    """Copy `.env` values into the process environment (existing env vars win)."""
    for key, value in _parse_env_file(ENV_FILE).items():
        os.environ.setdefault(key, value)


def get(name, default=""):
    load()
    return os.environ.get(name, default)


def lab_settings(argv=()):
    """catalog, schema, prefix: CLI args first, then `.env`/environment."""
    args = list(argv)
    catalog = (args[0] if len(args) > 0 else get("LAB_CATALOG", "main"))
    schema = (args[1] if len(args) > 1 else get("LAB_SCHEMA", "default"))
    prefix = (args[2] if len(args) > 2 else get("LAB_PREFIX", "stock_lab_dq"))
    return catalog, schema, prefix
