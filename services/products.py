"""Ordered USD spot markets shared by the four live feeds, API and observatory."""

ASSETS = ("BTC", "ETH", "SOL", "XRP", "DOGE", "ADA", "LINK", "AVAX", "LTC", "SUI", "XLM", "DOT")
PRODUCTS = tuple(f"{asset}-USD" for asset in ASSETS)
