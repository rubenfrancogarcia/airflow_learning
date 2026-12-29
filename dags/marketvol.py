r"""marketvol: download AAPL + TSLA 1-minute prices each weekday at 6 PM (NY time),
stage them in a shared directory, then run a query over both.

    t0 -> t1 -> t3 \
      \-> t2 -> t4 -> t5
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

# /tmp/data is bind-mounted into every container (see docker-compose.yml), so
# files written by one Celery worker are visible to all of them.
DATA_ROOT = Path("/tmp/data")
SYMBOLS = ("AAPL", "TSLA")
COLUMNS = ["datetime", "close", "high", "low", "open", "volume"]

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def download_stock_data(symbol: str, run_date: str) -> None:
    """Download 1-minute bars for `symbol` on `run_date` (YYYY-MM-DD) into /tmp/data/<run_date>/."""
    import yfinance as yf

    start = date.fromisoformat(run_date)
    if start > datetime.now(ZoneInfo("America/New_York")).date():
        raise ValueError(f"run_date {run_date} is in the future (NY time); Yahoo has no data for it")
    df = yf.download(symbol, start=start, end=start + timedelta(days=1), interval="1m", auto_adjust=False)
    if df.empty:
        raise ValueError(f"No data returned for {symbol} on {run_date} (market closed, or Yahoo throttling?)")
    df.columns = df.columns.get_level_values(0)  # newer yfinance returns (field, ticker) columns
    df = df.reset_index()
    out_dir = DATA_ROOT / run_date
    out_dir.mkdir(parents=True, exist_ok=True)
    df.to_csv(out_dir / f"{symbol}.csv", header=False, index=False)


def run_query(run_date: str) -> None:
    """Custom query over both symbols: per-symbol day high/low/range, volume and close-to-close change."""
    import pandas as pd

    src = DATA_ROOT / run_date / "final"
    frames = []
    for symbol in SYMBOLS:
        df = pd.read_csv(src / f"{symbol}.csv", header=None, names=COLUMNS)
        df.insert(0, "symbol", symbol)
        frames.append(df)
    data = pd.concat(frames, ignore_index=True)

    summary = data.groupby("symbol").agg(
        bars=("close", "size"),
        day_high=("high", "max"),
        day_low=("low", "min"),
        total_volume=("volume", "sum"),
        first_close=("close", "first"),
        last_close=("close", "last"),
    )
    summary["day_range"] = summary["day_high"] - summary["day_low"]
    summary["change_pct"] = (summary["last_close"] / summary["first_close"] - 1) * 100
    print(f"marketvol summary for {run_date}:\n{summary.round(2).to_string()}")
    summary.to_csv(src / "summary.csv")


with DAG(
    "marketvol",
    default_args=default_args,
    description="Download AAPL/TSLA 1m prices on weekdays at 6 PM and summarize them",
    schedule="0 18 * * 1-5",
    start_date=pendulum.datetime(2025, 1, 1, tz="America/New_York"),
    catchup=False,
) as dag:
    # data_interval_end is the run time (6 PM on the trading day). Airflow renders it in UTC, so
    # convert to NY first: a manual run after 7 PM NY is already "tomorrow" in UTC (a future date).
    run_date = "{{ data_interval_end.in_timezone('America/New_York') | ds }}"

    t0 = BashOperator(task_id="t0_make_dir", bash_command=f"mkdir -p {DATA_ROOT}/{run_date}")

    t1, t2 = (
        PythonOperator(
            task_id=f"t{i}_download_{symbol.lower()}",
            python_callable=download_stock_data,
            op_kwargs={"symbol": symbol, "run_date": run_date},
        )
        for i, symbol in ((1, "AAPL"), (2, "TSLA"))
    )

    t3, t4 = (
        BashOperator(
            task_id=f"t{i}_move_{symbol.lower()}",
            bash_command=(
                f"mkdir -p {DATA_ROOT}/{run_date}/final && "
                f"mv {DATA_ROOT}/{run_date}/{symbol}.csv {DATA_ROOT}/{run_date}/final/{symbol}.csv"
            ),
        )
        for i, symbol in ((3, "AAPL"), (4, "TSLA"))
    )

    t5 = PythonOperator(task_id="t5_query", python_callable=run_query, op_kwargs={"run_date": run_date})

    t0 >> [t1, t2]
    t1 >> t3
    t2 >> t4
    [t3, t4] >> t5
