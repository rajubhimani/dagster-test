"""
main.py — Quick reference for running this Dagster project.

The Dagster CLI is installed as part of the `dagster` package.
Use `uv run dagster <command>` to invoke it.

Common commands (see README.md for full list):
  uv run dagster dev                          # start UI + daemon
  uv run dagster asset list                   # list all assets
  uv run dagster asset materialize -a raw_sales_data --partition 2024-01-15
  uv run dagster job execute -j full_etl_job
"""


def main():
    import subprocess
    import sys

    print("Dagster Sales Pipeline — POC")
    print("=" * 40)
    print()
    print("Starting Dagster UI...")
    print("Open: http://localhost:3000")
    print()
    print("Press Ctrl+C to stop.")
    print()

    # Launch `dagster dev` — starts the UI, daemon, and loads your code
    subprocess.run(
        [sys.executable, "-m", "dagster", "dev"],
        check=True,
    )


if __name__ == "__main__":
    main()
