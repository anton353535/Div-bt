# ============================================================
# ЧАСТЬ 1. RSI УАЙЛДЕРА (ПО ЗАКРЫТИЯМ)
# ============================================================
class RSI:
    """Первое среднее — SMA, следующие — сглаживание Уайлдера."""
    def __init__(self, period):
        self.period = period
        self.previous = None
        self.count = 0
        self.gain = self.loss = 0.0

    def update(self, close):
        """Принимает ровно одно новое закрытие; None до прогрева."""
        if self.previous is None:
            self.previous = close
            return None
        change = close - self.previous
        self.previous = close
        up, down = max(change, 0), max(-change, 0)
        self.count += 1
        if self.count <= self.period:
            self.gain += up / self.period
            self.loss += down / self.period
        else:
            self.gain = (self.gain * (self.period - 1) + up) / self.period
            self.loss = (self.loss * (self.period - 1) + down) / self.period
        if self.count < self.period:
            return None
        if self.loss == 0:
            return 50.0 if self.gain == 0 else 100.0
        return 100 - 100 / (1 + self.gain / self.loss)

# ============================================================
# ЧАСТЬ 2. EMA И MACD
# ============================================================
class EMA:
    """Экспоненциальная средняя с начальным SMA."""
    def __init__(self, period):
        self.period = period
        self.alpha = 2 / (period + 1)
        self.count = 0
        self.total = 0.0
        self.value = None

    def update(self, value):
        if self.value is None:
            self.count += 1
            self.total += value
            if self.count == self.period:
                self.value = self.total / self.period
        else:
            self.value += self.alpha * (value - self.value)
        return self.value


class MACD:
    """Возвращает линию MACD, сигнальную EMA и гистограмму."""
    def __init__(self, fast, slow, signal):
        self.fast = EMA(fast)
        self.slow = EMA(slow)
        self.signal = EMA(signal)

    def update(self, close):
        fast, slow = self.fast.update(close), self.slow.update(close)
        if slow is None or fast is None:
            return None, None, None
        line = fast - slow
        signal = self.signal.update(line)
        return line, signal, None if signal is None else line - signal
