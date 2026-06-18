"""
Run dbt commands with project .env variables loaded.

Examples:
    python run_dbt.py debug
    python run_dbt.py run
    python run_dbt.py test
"""

import os
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parent
DBT_DIR = PROJECT_ROOT / "dbt_nyc_taxi"
LOCAL_DBT_BIN = PROJECT_ROOT / ".venv" / "Scripts" / "dbt.exe"
DBT_BIN = str(LOCAL_DBT_BIN) if LOCAL_DBT_BIN.exists() else "dbt"
REQUIRED_ENV_VARS = [
    "POSTGRES_HOST",
    "POSTGRES_PORT",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "POSTGRES_DB",
]


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")

    missing_vars = [name for name in REQUIRED_ENV_VARS if not os.getenv(name)]
    if missing_vars:
        missing = ", ".join(missing_vars)
        print(f"Missing required environment variables: {missing}", file=sys.stderr)
        return 1

    if len(sys.argv) == 1:
        print("Usage: python run_dbt.py <dbt-command> [args...]", file=sys.stderr)
        return 1

    command = [DBT_BIN, *sys.argv[1:]]
    return subprocess.run(command, cwd=DBT_DIR).returncode


if __name__ == "__main__":
    raise SystemExit(main())
