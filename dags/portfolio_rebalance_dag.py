import sys
import json
import logging
from pathlib import Path
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

PROJECT_ROOT = Path(__file__).parent.parent
sys.path.append(str(PROJECT_ROOT))

from portfolio_manager_agent import PortfolioAgent  # noqa: E402
from tools.market_data import get_market_session  # noqa: E402

STATE_PATH = str(PROJECT_ROOT / "data" / "mock_state.json")
CACHE_PATH = PROJECT_ROOT / "data" / "last_known_prices.json"

logger = logging.getLogger("portfolio_orchestrator")


def _agent():
    return PortfolioAgent(STATE_PATH)


# ---------------------------------------------------------------------------
# Failure handling: alert callback for the market-data task
# ---------------------------------------------------------------------------
def alert_on_market_data_failure(context):
    """on_failure_callback: fires after retries are exhausted.
    Mock alert — in production this would post to Slack/PagerDuty/email."""
    task_id = context["task_instance"].task_id
    dag_id = context["dag"].dag_id
    logger.error(
        "ALERT: %s in %s failed after all retries. Falling back to cached prices.",
        task_id, dag_id,
    )


# ---------------------------------------------------------------------------
# Task callables
# ---------------------------------------------------------------------------
def task_load_portfolio(**context):
    return _agent().step_load_portfolio()


def task_check_open_orders(**context):
    return _agent().step_check_open_orders()


def task_fetch_market_data(**context):
    """Primary market-data fetch. Raises on failure -> Airflow retries this
    task (see `retries`/`retry_delay` below) before falling through to the
    fallback task."""
    ti = context["ti"]
    portfolio = ti.xcom_pull(task_ids="load_portfolio_state")["portfolio"]
    result = _agent().step_fetch_market_data(portfolio)

    # Cache last-known-good prices for the fallback path.
    with open(CACHE_PATH, "w") as f:
        json.dump(result["prices"], f)

    return result


def task_fetch_market_data_fallback(**context):
    """Failure scenario: runs only if the primary fetch exhausted all
    retries. Uses the last cached prices so the pipeline can still produce
    a (conservative) action plan instead of halting entirely."""
    if CACHE_PATH.exists():
        with open(CACHE_PATH, "r") as f:
            prices = json.load(f)
        logger.warning("Using cached prices from %s due to market data outage.", CACHE_PATH)
    else:
        prices = {}
        logger.warning("No cached prices available; proceeding with empty price set.")

    return {
        "prices": prices,
        "market_session": get_market_session(),
        "trace": {
            "thought": "Market data feed unavailable after retries; used cached fallback prices.",
            "observation": {"prices": prices, "source": "cache_fallback"},
        },
    }


def _resolve_market_data(ti):
    """Pulls from whichever of primary/fallback market-data tasks actually ran."""
    primary = ti.xcom_pull(task_ids="fetch_market_data")
    if primary:
        return primary
    return ti.xcom_pull(task_ids="fetch_market_data_fallback")


def task_calculate_drift(**context):
    ti = context["ti"]
    portfolio = ti.xcom_pull(task_ids="load_portfolio_state")["portfolio"]
    market_data = _resolve_market_data(ti)
    return _agent().step_calculate_drift(portfolio, market_data["prices"])


def task_evaluate_risk(**context):
    ti = context["ti"]
    candidates = ti.xcom_pull(task_ids="calculate_allocation_drift")["rebalance_candidates"]
    return _agent().step_evaluate_risk(candidates)


def task_generate_decisions(**context):
    ti = context["ti"]
    candidates = ti.xcom_pull(task_ids="calculate_allocation_drift")["rebalance_candidates"]
    market_data = _resolve_market_data(ti)
    return _agent().step_generate_decisions(candidates, market_data["market_session"])


def task_validate_market_session(**context):
    ti = context["ti"]
    actions = ti.xcom_pull(task_ids="generate_rebalance_decisions")["actions"]
    market_data = _resolve_market_data(ti)
    return _agent().step_validate_market_session(actions, market_data["market_session"])


def branch_on_open_orders(**context):
    """Dependency rule: rebalancing/order submission cannot run while
    orders are open. Branches the DAG accordingly."""
    ti = context["ti"]
    open_orders = ti.xcom_pull(task_ids="check_open_orders")["open_orders"]
    return "skip_submission_open_orders" if open_orders else "submit_orders"


def task_submit_orders(**context):
    ti = context["ti"]
    actions = ti.xcom_pull(task_ids="validate_market_session")["actions"]
    open_orders = ti.xcom_pull(task_ids="check_open_orders")["open_orders"]
    return _agent().step_submit_orders(actions, open_orders)


def task_skip_submission(**context):
    logger.info("Order submission skipped: open orders already exist.")
    return {"submitted": [], "skipped": True, "trace": {"thought": "Skipped: open orders present.", "observation": {}}}


def task_produce_action_plan(**context):
    ti = context["ti"]
    market_data = _resolve_market_data(ti)
    submit_result = ti.xcom_pull(task_ids="submit_orders") or ti.xcom_pull(task_ids="skip_submission_open_orders")
    actions = ti.xcom_pull(task_ids="validate_market_session")["actions"]

    traces = [
        ti.xcom_pull(task_ids="load_portfolio_state")["trace"],
        market_data["trace"],
        ti.xcom_pull(task_ids="check_open_orders")["trace"],
        ti.xcom_pull(task_ids="calculate_allocation_drift")["trace"],
        ti.xcom_pull(task_ids="evaluate_risk_thresholds")["trace"],
        ti.xcom_pull(task_ids="generate_rebalance_decisions")["trace"],
        ti.xcom_pull(task_ids="validate_market_session")["trace"],
        submit_result["trace"],
    ]

    plan = _agent().step_produce_action_plan(market_data["market_session"], actions, traces)
    logger.info("DAILY ACTION PLAN:\n%s", json.dumps(plan, indent=2))
    return plan


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
default_args = {
    "owner": "portfolio-manager",
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="portfolio_rebalance_dag",
    description="Daily pre-market portfolio rebalance planning & execution",
    default_args=default_args,
    # External trigger: scheduled to run every weekday at 7:30am, ahead of
    # market open, so pre-market analysis is ready before the bell.
    schedule_interval="30 7 * * 1-5",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["portfolio", "rebalance"],
) as dag:

    load_portfolio_state = PythonOperator(
        task_id="load_portfolio_state",
        python_callable=task_load_portfolio,
    )

    check_open_orders = PythonOperator(
        task_id="check_open_orders",
        python_callable=task_check_open_orders,
    )

    # Failure scenario: market data feed unavailable -> retry 3x with backoff,
    # alert, then fall back to last cached prices instead of halting the DAG.
    fetch_market_data = PythonOperator(
        task_id="fetch_market_data",
        python_callable=task_fetch_market_data,
        retries=3,
        retry_delay=timedelta(minutes=2),
        retry_exponential_backoff=True,
        on_failure_callback=alert_on_market_data_failure,
    )

    fetch_market_data_fallback = PythonOperator(
        task_id="fetch_market_data_fallback",
        python_callable=task_fetch_market_data_fallback,
        trigger_rule="all_failed",
    )

    calculate_allocation_drift = PythonOperator(
        task_id="calculate_allocation_drift",
        python_callable=task_calculate_drift,
        trigger_rule="none_failed_min_one_success",
    )

    evaluate_risk_thresholds = PythonOperator(
        task_id="evaluate_risk_thresholds",
        python_callable=task_evaluate_risk,
    )

    generate_rebalance_decisions = PythonOperator(
        task_id="generate_rebalance_decisions",
        python_callable=task_generate_decisions,
    )

    validate_market_session = PythonOperator(
        task_id="validate_market_session",
        python_callable=task_validate_market_session,
    )

    branch_open_orders = BranchPythonOperator(
        task_id="branch_open_orders",
        python_callable=branch_on_open_orders,
    )

    submit_orders = PythonOperator(
        task_id="submit_orders",
        python_callable=task_submit_orders,
    )

    skip_submission_open_orders = PythonOperator(
        task_id="skip_submission_open_orders",
        python_callable=task_skip_submission,
    )

    produce_daily_action_plan = PythonOperator(
        task_id="produce_daily_action_plan",
        python_callable=task_produce_action_plan,
        trigger_rule="none_failed_min_one_success",
    )

    # --- Dependencies / DAG shape ---
    # load_portfolio_state, check_open_orders, and fetch_market_data all run
    # in parallel (no inputs depend on each other).
    fetch_market_data >> fetch_market_data_fallback

    [load_portfolio_state, fetch_market_data, fetch_market_data_fallback] >> calculate_allocation_drift
    calculate_allocation_drift >> evaluate_risk_thresholds
    # Risk check must pass before decisions/orders are generated.
    evaluate_risk_thresholds >> generate_rebalance_decisions >> validate_market_session

    [check_open_orders, validate_market_session] >> branch_open_orders
    branch_open_orders >> [submit_orders, skip_submission_open_orders]
    [submit_orders, skip_submission_open_orders] >> produce_daily_action_plan
