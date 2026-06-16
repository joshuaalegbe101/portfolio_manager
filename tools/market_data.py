import random
import json
from datetime import datetime
from pathlib import Path

def load_config():
    """Load market configuration from config.json"""
    config_path = Path(__file__).parent.parent / "config" / "config.json"
    try:
        with open(config_path, "r") as f:
            return json.load(f)
    except FileNotFoundError:
        raise FileNotFoundError(f"Config file not found at {config_path}")
    except json.JSONDecodeError as e:
        raise ValueError(f"Invalid JSON in config file: {e}")

def get_market_prices(symbols):
    """
    Fetch market prices
    Uses base prices from config and applies random volatility.
    """
    try:
        config = load_config()
        base_prices = config.get("market_data", {}).get("base_prices", {})
        volatility = config.get("market_data", {}).get("price_volatility", 0.02)

        prices = {}
        for symbol in symbols:
            if symbol in base_prices:
                base_price = base_prices[symbol]
                # Apply volatility
                price_change = random.uniform(-volatility, volatility)
                simulated_price = base_price * (1 + price_change)
                prices[symbol] = round(simulated_price, 2)
            else:
                # Default price for unknown symbols
                prices[symbol] = round(100.00 * (1 + random.uniform(-volatility, volatility)), 2)

        return prices
    except (FileNotFoundError, ValueError, KeyError) as e:
        raise RuntimeError(f"Error fetching market prices: {e}")

def get_market_session():
    hour = datetime.now().hour
    if 4 <= hour < 9:
        return "PRE_MARKET"

    elif 9 <= hour < 16:
        return "MARKET_HOURS"

    else:
        return "AFTER_HOURS"