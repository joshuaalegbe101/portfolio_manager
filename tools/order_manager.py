import uuid
from datetime import datetime


def has_open_orders(state):
    """Returns the list of currently open orders (empty list = none)."""
    return state.get("open_orders", [])


def submit_order(action):
    """Mock order submission. Always 'succeeds' and returns a fake order id."""
    return {
        "order_id": str(uuid.uuid4()),
        "symbol": action["symbol"],
        "side": action["recommended_action"],
        "order_type": action.get("order_type", "MARKET"),
        "status": "SUBMITTED",
        "submitted_at": datetime.utcnow().isoformat(),
    }
