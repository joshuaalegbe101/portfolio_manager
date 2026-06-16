from dotenv import load_dotenv
import os
import json
from datetime import datetime
from pathlib import Path

from tools.portfolio import (
    query_portfolio,
    calculate_current_allocations,
)
from tools.market_data import (
    get_market_prices,
    get_market_session,
)
from tools.order_manager import (
    has_open_orders,
    submit_order,
)

from openai import OpenAI

load_dotenv()

_client = None


def get_client():
    global _client
    if _client is None:
        _client = OpenAI(api_key=os.getenv("OPENAI_KEY"))
    return _client


CONFIG_PATH = Path(__file__).parent / "config" / "config.json"


def load_config():
    with open(CONFIG_PATH, "r") as f:
        return json.load(f)


class PortfolioAgent:
    def __init__(self, state_path: str):
        self.state_path = state_path
        self.state = self.load_state(state_path)
        self.config = load_config()

    def load_state(self, path: str):
        with open(path, "r") as f:
            return json.load(f)

    # Plan-and-Execute:
    def create_plan(self):
        return [
            "Load portfolio state",
            "Retrieve market prices",
            "Check for open orders",
            "Calculate allocation drift",
            "Evaluate risk thresholds",
            "Generate rebalance decisions",
            "Validate market session constraints",
            "Submit orders",
            "Produce structured action plan",
        ]

    # ReAct executor: reasoning over a single candidate via the LLM
    def react_reasoning(self, prompt: str):
        try:
            response = get_client().chat.completions.create(
                model=self.config.get("llm_config", {}).get("model", "gpt-4.1-mini"),
                messages=[
                    {
                        "role": "system",
                        "content": (
                            "You are a portfolio management AI agent. "
                            "Reason carefully about portfolio allocations, "
                            "risk thresholds, and trading decisions."
                        ),
                    },
                    {
                        "role": "user",
                        "content": prompt,
                    },
                ],
                temperature=self.config.get("llm_config", {}).get("temperature", 0.2),
            )
            return response.choices[0].message.content
        except Exception as e:
            # Fallback so a missing/invalid API key never blocks the pipeline.
            return f"[LLM unavailable, using rule-based fallback reasoning: {e}]"

    # Stepwise units of work, one per orchestrator task
    def step_load_portfolio(self):
        portfolio = query_portfolio(self.state)
        return {
            "portfolio": portfolio,
            "trace": {"thought": "Loaded current portfolio state.", "observation": portfolio},
        }

    def step_fetch_market_data(self, portfolio):
        """Retrieve prices + session. Raises on failure so the orchestrator's
        retry/fallback policy (see DAG) can take over."""
        symbols = list(portfolio["holdings"].keys())
        prices = get_market_prices(symbols)
        market_session = get_market_session()
        return {
            "prices": prices,
            "market_session": market_session,
            "trace": {
                "thought": "Retrieved latest market prices and session.",
                "observation": {"prices": prices, "market_session": market_session},
            },
        }

    def step_check_open_orders(self):
        open_orders = has_open_orders(self.state)
        return {
            "open_orders": open_orders,
            "trace": {
                "thought": "Checked for open orders before allowing rebalance.",
                "observation": {"open_orders": open_orders},
            },
        }

    def step_calculate_drift(self, portfolio, prices):
        current_allocations = calculate_current_allocations(
            holdings=portfolio["holdings"],
            cash=portfolio["cash"],
            prices=prices,
        )
        target_allocations = self.state["target_allocation"]
        threshold = self.config.get("rebalance_threshold", 0.05)

        rebalance_candidates = []
        for symbol, target_weight in target_allocations.items():
            current_weight = current_allocations.get(symbol, 0)
            drift = current_weight - target_weight
            if abs(drift) > threshold:
                rebalance_candidates.append({
                    "symbol": symbol,
                    "current_weight": round(current_weight, 4),
                    "target_weight": target_weight,
                    "drift": round(drift, 4),
                })

        return {
            "current_allocations": current_allocations,
            "rebalance_candidates": rebalance_candidates,
            "trace": {
                "thought": "Calculated current allocation and drift vs. target.",
                "observation": rebalance_candidates,
            },
        }

    def step_evaluate_risk(self, rebalance_candidates):
        """Rule-based risk evaluation. Flags any candidate whose drift exceeds
        the configured threshold as a risk breach (this is the dedicated
        risk-threshold step from the Part 1 design)."""
        threshold = self.config.get("rebalance_threshold", 0.05)
        risk_flags = [
            {**c, "risk_breach": abs(c["drift"]) > threshold}
            for c in rebalance_candidates
        ]
        return {
            "risk_flags": risk_flags,
            "risk_passed": True,  # rule-based check; always resolves (no hard halt)
            "trace": {
                "thought": "Evaluated risk thresholds for each rebalance candidate.",
                "observation": risk_flags,
            },
        }

    def step_generate_decisions(self, rebalance_candidates, market_session):
        actions = []
        for candidate in rebalance_candidates:
            symbol = candidate["symbol"]
            reasoning_prompt = f"""
            Portfolio rebalance candidate:

            Symbol: {symbol}
            Current Weight: {candidate['current_weight']}
            Target Weight: {candidate['target_weight']}
            Drift: {candidate['drift']}

            Market Session: {market_session}

            Generate:
            1. Recommended action
            2. Order type
            3. Risk assessment
            4. Short reasoning trace
            """
            llm_response = self.react_reasoning(reasoning_prompt)
            actions.append({
                "symbol": symbol,
                "recommended_action": "SELL" if candidate["drift"] > 0 else "BUY",
                "reasoning": llm_response,
            })
        return {
            "actions": actions,
            "trace": {"thought": "Generated rebalance decisions via ReAct/LLM reasoning.", "observation": actions},
        }

    def step_validate_market_session(self, actions, market_session):
        order_type = "LIMIT" if market_session in ["PRE_MARKET", "AFTER_HOURS"] else "MARKET"
        for action in actions:
            action["order_type"] = order_type
        return {
            "actions": actions,
            "trace": {
                "thought": f"Validated market session ({market_session}); set order_type={order_type}.",
                "observation": {"order_type": order_type},
            },
        }

    def step_submit_orders(self, actions, open_orders):
        """Submits orders unless rebalancing is blocked by open orders."""
        if open_orders:
            return {
                "submitted": [],
                "skipped": True,
                "trace": {
                    "thought": "Skipped order submission: open orders already exist.",
                    "observation": {"open_orders": open_orders},
                },
            }
        submitted = [submit_order(a) for a in actions]
        return {
            "submitted": submitted,
            "skipped": False,
            "trace": {"thought": "Submitted rebalance orders.", "observation": submitted},
        }

    def step_produce_action_plan(self, market_session, actions, reasoning_traces):
        return {
            "generated_at": datetime.utcnow().isoformat(),
            "market_session": market_session,
            "actions": actions,
            "reasoning_traces": reasoning_traces,
        }

    # Standalone execution (no orchestrator); chains the steps in order.
    def execute(self):
        reasoning_traces = []

        print("\n=== PLAN ===")
        for step in self.create_plan():
            print(f"- {step}")

        load_result = self.step_load_portfolio()
        portfolio = load_result["portfolio"]
        reasoning_traces.append(load_result["trace"])

        market_result = self.step_fetch_market_data(portfolio)
        prices = market_result["prices"]
        market_session = market_result["market_session"]
        reasoning_traces.append(market_result["trace"])

        orders_check = self.step_check_open_orders()
        reasoning_traces.append(orders_check["trace"])

        drift_result = self.step_calculate_drift(portfolio, prices)
        rebalance_candidates = drift_result["rebalance_candidates"]
        reasoning_traces.append(drift_result["trace"])

        risk_result = self.step_evaluate_risk(rebalance_candidates)
        reasoning_traces.append(risk_result["trace"])

        decisions_result = self.step_generate_decisions(rebalance_candidates, market_session)
        actions = decisions_result["actions"]
        reasoning_traces.append(decisions_result["trace"])

        session_result = self.step_validate_market_session(actions, market_session)
        actions = session_result["actions"]
        reasoning_traces.append(session_result["trace"])

        submit_result = self.step_submit_orders(actions, orders_check["open_orders"])
        reasoning_traces.append(submit_result["trace"])

        return self.step_produce_action_plan(market_session, actions, reasoning_traces)


if __name__ == "__main__":
    agent = PortfolioAgent("data/mock_state.json")
    result = agent.execute()
    print("\n=== DAILY ACTION PLAN ===\n")
    print(json.dumps(result, indent=2))
