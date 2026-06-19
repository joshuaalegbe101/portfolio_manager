# Welcome to Upgrading The Investment Portfolio Manager
***

## Task
### Context
The goal of this project is to build an agentic AI portfolio management system capable of generating structured portfolio rebalance decisions from a given portfolio state.
The system must:
- Analyze allocation drift,
- Evaluate portfolio risk thresholds,
- Generate rebalance recommendations,
- Produce an auditable daily action plan with reasoning traces.

The system must reason over structured financial state, interact with external tools, and produce traceable decisions suitable for inspection and validation.

### Current Objective
In this iteration of the project, a workflow orchestrator system needs to be implemented so investment tasks run in the correct order, with dependency management and failure handling.

## Description
The project utiliizes Apache Airflow fo the orchestartion layer, deciding **when** to do something as else as **in what order**.

### Layers

```
Orchestration Layer (dags/portfolio_rebalance_dag.py)
        |  decides WHEN / in what ORDER — schedule, retries, branching
        v
Planning Layer (portfolio_manager_agent.py — PortfolioAgent)
        |  decides WHAT to do — Plan-and-Execute + ReAct reasoning
        v
Tools Layer (tools/portfolio.py, tools/market_data.py, tools/order_manager.py)
        |  mocked I/O — holdings, prices, market session, orders
```

See `system_design_diagram.png` for the full diagram.


## Installation
Install Python 3.10.8 at least

Install dependencies:

```bash
pip install -r requirements.txt
```

Create a `.env` file:

```env
OPENAI_KEY=your_api_key_here
```

## Usage
Run the agent directly:

```bash
python portfolio_manager_agent.py
```

The agent will:
1. Load the mock portfolio state from `data/mock_state.json`
2. Retrieve market prices (with realistic volatility simulation)
3. Analyze allocation drift against target allocations
4. Generate rebalance decisions for positions exceeding the configurable threshold
5. Produce a structured daily action plan with reasoning traces

### Configuration

Edit `config/config.json` to adjust:

```json
{
  "rebalance_threshold": 0.05,
  "risk_profiles": {
    "conservative": 0.03,
    "moderate": 0.05,
    "aggressive": 0.10
  },
  "market_data": {
    "price_volatility": 0.02,
    "base_prices": { ... }
  },
  "llm_config": {
    "model": "gpt-4.1-mini",
    "temperature": 0.2,
    "timeout_seconds": 30
  }
}
```

### Expected Output

The agent produces a JSON action plan with:
- Timestamp of execution
- Current market session (PRE_MARKET / MARKET_HOURS / AFTER_HOURS)
- List of rebalance actions with:
  - Symbol and recommended action (BUY/SELL)
  - Order type (LIMIT for extended hours, MARKET for regular hours)
  - LLM reasoning trace
- Complete execution trace showing all observations and calculations

### Running the orchestrator

```bash
pip install -r requirements.txt
export AIRFLOW_HOME=~/airflow
airflow standalone          # one-time dev setup; prints an admin password
ln -s "$(pwd)/dags/portfolio_rebalance_dag.py" "$AIRFLOW_HOME/dags/"
# In the Airflow UI (http://localhost:8080), unpause and trigger
# "portfolio_rebalance_dag", or run a single task locally with:
airflow tasks test portfolio_rebalance_dag load_portfolio_state 2026-06-16
```

The agent's own standalone mode (`python portfolio_manager_agent.py`)
remains the fastest way to sanity-check planning logic without spinning up
Airflow.

### The Core Team


<span><i>Made at <a href='https://qwasar.io'>Qwasar SV -- Software Engineering School</a></i></span>
<span><img alt='Qwasar SV -- Software Engineering School's Logo' src='https://storage.googleapis.com/qwasar-public/qwasar-logo_50x50.png' width='20px' /></span>
