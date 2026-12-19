"""Public feeds shared by the ingestion service and local capture CLI."""

from .bitfinex import BitfinexExchange
from .bitstamp import BitstampExchange
from .coinbase import CoinbaseExchange
from .kraken import KrakenExchange

VENUES = {cls.name: cls for cls in (CoinbaseExchange, KrakenExchange, BitstampExchange, BitfinexExchange)}
