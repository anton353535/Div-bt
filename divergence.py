# ============================================================
# ЧАСТЬ 1. ИМПОРТЫ И МОДЕЛИ ДАННЫХ
# ============================================================
from collections import deque
from dataclasses import dataclass, asdict
from indicators import RSI, MACD
from settings import TIMEFRAMES, warmup_bars


@dataclass(frozen=True)
class Candle:
    time: int  # Время открытия в миллисекундах UTC.
    open: float
    high: float
    low: float
    close: float


@dataclass(frozen=True)
class Point:
    candle: Candle
    rsi: float | None
    line: float | None
    signal: float | None
    histogram: float | None
    index: int


@dataclass(frozen=True)
class Signal:
    symbol: str
    timeframe: str
    source: str
    kind: str
    pivot1_ms: int
    pivot2_ms: int
    confirmed_ms: int
    price1: float
    price2: float
    close: float
    rsi1: float | None
    rsi2: float | None
    macd1: float | None
    macd2: float | None
    signal1: float | None
    signal2: float | None
    histogram1: float | None
    histogram2: float | None
    macd_source: str
    confirmation_rsi: float | None
    confirmation_macd: float | None
    confirmation_signal: float | None
    confirmation_histogram: float | None

    @property
    def key(self):
        """Идентичность не зависит от перезапуска, цены и времени обнаружения."""
        return f"{self.symbol}|{self.timeframe}|{self.source}|{self.kind}|{self.pivot1_ms}|{self.pivot2_ms}"

    def as_dict(self):
        return asdict(self)

# ============================================================
# ЧАСТЬ 2. КЛАССИФИКАЦИЯ И ПОДТВЕРЖДЕНИЕ PIVOT
# ============================================================
def classify(side, p1, p2, v1, v2, min_price=0, min_indicator=0):
    """Сравнивает цену и индикатор; равенство не является дивергенцией."""
    if v1 is None or v2 is None or p1 <= 0:
        return None
    dp, dv = p2 - p1, v2 - v1
    if not dp or not dv or abs(dp) / p1 * 100 < min_price or abs(dv) < min_indicator:
        return None
    if side == "low":
        if dp < 0 < dv:
            return "regular_bullish"
        if dv < 0 < dp:
            return "hidden_bullish"
    else:
        if dv < 0 < dp:
            return "regular_bearish"
        if dp < 0 < dv:
            return "hidden_bearish"
    return None


def is_pivot(window, left, side):
    """Строгий экстремум: одинаковые соседние цены исключают плато."""
    attr = "low" if side == "low" else "high"
    values = [getattr(p.candle, attr) for p in window]
    center = values[left]
    others = values[:left] + values[left + 1:]
    return all(center < x for x in others) if side == "low" else all(center > x for x in others)

# ============================================================
# ЧАСТЬ 3. ПОТОКОВЫЙ ДВИЖОК ДИВЕРГЕНЦИЙ
# ============================================================
class Engine:
    """Один экземпляр на пару/таймфрейм; память ограничена окном Pivot."""
    def __init__(self, symbol, timeframe, cfg):
        self.symbol, self.timeframe, self.cfg = symbol, timeframe, cfg
        self.step = TIMEFRAMES[timeframe] * 1000
        self.reset()

    def reset(self):
        """При пропуске свечи не соединяет экстремумы через разрыв."""
        i, d = self.cfg["indicators"], self.cfg["divergence"]
        self.rsi = RSI(i["rsi_period"])
        self.macd = MACD(i["macd_fast"], i["macd_slow"], i["macd_signal"])
        self.window = deque(maxlen=d["pivot_left"] + d["pivot_right"] + 1)
        self.pivots = {"low": deque(), "high": deque()}
        self.last = None
        self.index = -1

    def push(self, candle):
        """Обрабатывает новую закрытую свечу один раз; выдаёт новые сигналы."""
        if self.last is not None:
            if candle.time <= self.last:
                return []
            if candle.time != self.last + self.step:
                self.reset()
        self.last = candle.time
        self.index += 1
        rsi = self.rsi.update(candle.close)
        line, signal, hist = self.macd.update(candle.close)
        point = Point(candle, rsi, line, signal, hist, self.index)
        self.window.append(point)
        if len(self.window) != self.window.maxlen:
            return []
        d = self.cfg["divergence"]
        center = self.window[d["pivot_left"]]
        if center.index < warmup_bars(self.cfg):
            return []
        found = []
        for side in ("low", "high"):
            old = self.pivots[side]
            while old and center.index - old[0].index > d["max_bars"]:
                old.popleft()
            if not is_pivot(self.window, d["pivot_left"], side):
                continue
            # Ближайший предыдущий подходящий по расстоянию ценовой Pivot.
            previous = next((p for p in reversed(old)
                             if center.index - p.index >= d["min_bars"]), None)
            if previous is not None:
                found.extend(self.compare(side, previous, center, point))
            old.append(center)
        return found

    def compare(self, side, a, b, confirmation):
        """Индикаторы сравниваются независимо в одних ценовых Pivot."""
        i, d = self.cfg["indicators"], self.cfg["divergence"]
        attr = "low" if side == "low" else "high"
        p1, p2 = getattr(a.candle, attr), getattr(b.candle, attr)
        macd_attr = i["macd_source"]
        def make(source, kind):
            return Signal(self.symbol, self.timeframe, source, kind,
                          a.candle.time, b.candle.time, confirmation.candle.time + self.step,
                          p1, p2, confirmation.candle.close, a.rsi, b.rsi,
                          a.line, b.line, a.signal, b.signal, a.histogram, b.histogram,
                          macd_attr, confirmation.rsi, confirmation.line,
                          confirmation.signal, confirmation.histogram)
        result = []
        r = classify(side, p1, p2, a.rsi, b.rsi, d["min_price_change_percent"], d["min_rsi_change"]) if i["rsi_enabled"] else None
        m = classify(side, p1, p2, getattr(a, macd_attr), getattr(b, macd_attr),
                     d["min_price_change_percent"], d["min_macd_change"]) if i["macd_enabled"] else None
        if r:
            result.append(make("rsi", r))
        if m:
            result.append(make("macd", m))
        if r and r == m and d["combined_enabled"]:
            result.append(make("combined", r))
        return result
