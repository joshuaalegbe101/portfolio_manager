def query_portfolio(state):
    return {
        "cash": state["cash"],
        "holdings": state["holdings"],
    }

def calculate_current_allocations(
    holdings,
    cash,
    prices,
):

    total_value = cash
    values = {}
    for symbol, shares in holdings.items():
        market_value = shares * prices[symbol]
        values[symbol] = market_value
        total_value += market_value

    allocations = {}
    for symbol, value in values.items():
        allocations[symbol] = value / total_value

    return allocations