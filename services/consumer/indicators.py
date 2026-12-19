import math
import statistics
import sys
from collections import deque


class RunningEMA:
    def __init__(self, window_size: int) -> None:
        if window_size < 1:
            raise ValueError("window_size must be positive")
        self.window_size = window_size
        self.ema: float | None = None
        self._seed = 0.0
        self._count = 0
        self.multiplier: float = 2 / (window_size + 1)

    def add(self, price: float) -> float:
        if self.ema is None:
            self._seed += price
            self._count += 1
            if self._count == self.window_size:
                self.ema = self._seed / self.window_size
            return self.ema if self.ema is not None else price
        self.ema += (price - self.ema) * self.multiplier
        return self.ema


class RunningSMA:
    def __init__(self, window_size: int) -> None:
        if window_size < 1:
            raise ValueError("window_size must be positive")
        self.window_size: int = window_size
        self.window: deque[float] = deque(maxlen=window_size)

        self._total = self._error = 0.0

    def _accumulate(self, value: float) -> None:
        # Neumaier compensation recovers small terms even when a large price exits.
        total = self._total
        updated = total + value
        if abs(total) >= abs(value):
            self._error += (total - updated) + value
        else:
            self._error += (value - updated) + total
        self._total = updated

    def add(self, price: float) -> float:
        # CPython 3.12's compensated sum wins on short windows. Bound its
        # work by a fixed cutoff, independent of the requested window size.
        if self.window_size <= 50:
            self.window.append(price)
            return sum(self.window) / len(self.window)
        if len(self.window) == self.window_size:
            self._accumulate(-self.window[0])
        self.window.append(price)
        self._accumulate(price)
        return (self._total + self._error) / len(self.window)


class RunningRSI:
    def __init__(self, window_size: int):
        if window_size < 1:
            raise ValueError("window_size must be positive")
        self.window_size = window_size
        self.avg_gain: float | None = None
        self.avg_loss: float | None = None
        self.prev_price: float | None = None
        self._count = 0
        self._gain = self._loss = 0.0

    def add(self, price: float) -> float | None:
        if self.prev_price is None:
            self.prev_price = price
            return None
        change = price - self.prev_price
        self.prev_price = price
        if self.avg_gain is None:
            self._count += 1
            self._gain += max(change, 0)
            self._loss += max(-change, 0)
            if self._count == self.window_size:
                self.avg_gain = self._gain / self.window_size
                self.avg_loss = self._loss / self.window_size
                return self._rsi()
            return None
        self.avg_gain = (self.avg_gain * (self.window_size - 1) + max(change, 0)) / self.window_size
        self.avg_loss = (self.avg_loss * (self.window_size - 1) + max(-change, 0)) / self.window_size
        return self._rsi()

    def _rsi(self) -> float:
        if self.avg_loss == 0:
            return 100.0
        rs = self.avg_gain / self.avg_loss
        return 100 - (100 / (1 + rs))


class RollingMoments:
    """Exact rolling sums for binary floats, rounded only at output.

    Each float is an integer divided by a power of two. Track the largest
    denominator seen, so even tiny spreads on expensive assets survive the
    subtraction n * sum(x²) - sum(x)². No window rescan on eviction.
    """

    def __init__(self, window_size: int):
        if window_size < 1:
            raise ValueError("window_size must be positive")
        self._window = deque(maxlen=window_size)
        self._scale = 1
        self._total = self._squares = 0

    def add(self, value: float) -> tuple[float, float] | None:
        if not math.isfinite(value):
            raise ValueError("expected a finite value")
        numerator, denominator = value.as_integer_ratio()
        if denominator > self._scale:
            factor = denominator // self._scale
            self._total *= factor
            self._squares *= factor * factor
            self._scale = denominator
        if len(self._window) == self._window.maxlen:
            old, scale = self._window[0]
            units = old * (self._scale // scale)
            self._total -= units
            self._squares -= units * units
        self._window.append((numerator, denominator))
        units = numerator * (self._scale // denominator)
        self._total += units
        self._squares += units * units
        n = len(self._window)
        if n < self._window.maxlen:
            return None
        divisor = n * self._scale
        spread = n * self._squares - self._total**2
        try:
            variance = spread / (divisor**2)
        except OverflowError:
            variance = math.inf
        if spread and not sys.float_info.min <= variance < math.inf:
            # The variance may not fit in a float even when its square root does.
            sigma = statistics.pstdev(num / den for num, den in self._window)
        else:
            sigma = math.sqrt(variance)
        return self._total / divisor, sigma


# Installing the local extension is the opt-in. A broken install should fail loudly.
try:
    from flux_native import RollingMoments as DefaultMoments
except ModuleNotFoundError as error:
    if error.name != "flux_native":
        raise
    DefaultMoments = RollingMoments

MOMENTS_BACKEND = "python" if DefaultMoments is RollingMoments else "rust"


class IndicatorSet:
    """Maintain one instance per exchange/product, in trade arrival order."""

    def __init__(self, *, moments_factory=DefaultMoments) -> None:
        self._sma = RunningSMA(5)
        self._rsi = RunningRSI(14)
        self._fast = RunningEMA(12)
        self._slow = RunningEMA(26)
        self._signal = RunningEMA(9)
        self._prices = moments_factory(20)
        self._returns = moments_factory(20)
        self._previous: float | None = None

    def add(self, price: float) -> dict[str, float | None]:
        if not math.isfinite(price) or price <= 0:
            raise ValueError("expected a finite positive price")

        fast = self._fast.add(price)
        self._slow.add(price)
        macd = signal = histogram = None
        if self._slow.ema is not None:
            macd = fast - self._slow.ema
            self._signal.add(macd)
            signal = self._signal.ema
            if signal is not None:
                histogram = macd - signal

        lower = middle = upper = None
        if moments := self._prices.add(price):
            middle, sigma = moments
            lower, upper = middle - 2 * sigma, middle + 2 * sigma

        return {
            "sma_5": self._sma.add(price),
            "rsi_14": self._rsi.add(price),
            "ema_12": fast,
            "bb_lower_20": lower,
            "bb_middle_20": middle,
            "bb_upper_20": upper,
            "macd": macd,
            "macd_signal": signal,
            "macd_histogram": histogram,
            "volatility_20": self._volatility(price),
        }

    def _volatility(self, price: float) -> float | None:
        previous, self._previous = self._previous, price
        if previous is None:
            return None
        # log1p preserves tiny returns. For large moves the ratio can overflow
        # or round down to zero, so subtract the individual logarithms instead.
        relative = (price - previous) / previous
        change = math.log1p(relative) if abs(relative) < 0.5 else math.log(price) - math.log(previous)
        moments = self._returns.add(change)
        return moments[1] if moments is not None else None
