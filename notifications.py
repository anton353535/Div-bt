# ============================================================
# ЧАСТЬ 1. ИМПОРТЫ И ГЕНЕРАЦИЯ ЗВУКА
# ============================================================
import io
import logging
import math
import queue
import struct
import threading
import wave
from datetime import datetime, timezone
from settings import ROOT, SOURCES

log = logging.getLogger(__name__)
NAMES = {"regular_bullish": "SHORT Обычная бычья", "regular_bearish": "LONG Обычная медвежья",
         "hidden_bullish": "SHORT Скрытая бычья", "hidden_bearish": "LONG Скрытая медвежья"}


def sound_bytes(sound, volume):
    """Генерирует PCM WAV или масштабирует пользовательский 16-bit PCM WAV."""
    if sound["wav"]:
        with wave.open(str(ROOT / sound["wav"]), "rb") as src:
            if src.getsampwidth() != 2 or src.getcomptype() != "NONE":
                raise ValueError("WAV должен быть несжатым PCM 16-bit")
            channels, rate = src.getnchannels(), src.getframerate()
            if src.getnframes() > rate * 10:
                raise ValueError("WAV должен быть не длиннее 10 секунд")
            data = src.readframes(src.getnframes())
        samples = [round(x[0] * volume / 100) for x in struct.iter_unpack("<h", data)]
    else:
        channels, rate = 1, 22050
        count = rate * sound["duration_ms"] // 1000
        fade = max(1, rate // 100)
        samples = [int(24000 * volume / 100 * min(1, j/fade, (count-1-j)/fade) *
                       math.sin(2*math.pi*sound["frequency_hz"]*j/rate)) for j in range(count)]
    result = io.BytesIO()
    with wave.open(result, "wb") as out:
        out.setnchannels(channels)
        out.setsampwidth(2)
        out.setframerate(rate)
        out.writeframes(struct.pack(f"<{len(samples)}h", *samples))
    return result.getvalue()

# ============================================================
# ЧАСТЬ 2. WINDOWS: ОЧЕРЕДЬ И УПРАВЛЕНИЕ ГРОМКОСТЬЮ
# ============================================================
class Sounds:
    """Один фоновый поток, чтобы звуки не блокировали рыночные данные."""
    def __init__(self, cfg):
        self.cfg = cfg
        self.q = queue.Queue(maxsize=cfg["sound_queue_limit"])
        self.audio = {s: sound_bytes(cfg["sounds"][s], cfg["volume"]) for s in SOURCES}
        self.thread = threading.Thread(target=self.worker, daemon=True)
        self.thread.start()

    def worker(self):
        while True:
            source = self.q.get()
            try:
                import winsound
                for _ in range(self.cfg["sounds"][source]["repeat"]):
                    winsound.PlaySound(self.audio[source], winsound.SND_MEMORY)
            except Exception as exc:
                log.warning("Звук Windows недоступен: %s", exc)
            finally:
                self.q.task_done()

    def play(self, source):
        if not self.cfg["enabled"] or not self.cfg["volume"]:
            return
        try:
            self.q.put_nowait(source)
        except queue.Full:
            log.warning("Очередь звуков заполнена; сигнал сохранён без звука")

# ============================================================
# ЧАСТЬ 3. ОТОБРАЖЕНИЕ СИГНАЛОВ И ФИЛЬТР УВЕДОМЛЕНИЙ
# ============================================================
def publish(signals, cfg, sounds, now_ms):
    """Печатает все новые сигналы; звук отдельно регулируется конфигом."""
    n = cfg["notifications"]
    def fmt(x):
        return "—" if x is None else f"{x:.8g}"
    def eligible(s):
        return n["enabled"] and n["volume"] > 0 and n[s.source][s.kind] and 0 <= now_ms-s.confirmed_ms <= n["max_alert_age_minutes"]*60000
    matches = {(s.kind, s.pivot1_ms, s.pivot2_ms) for s in signals if s.source == "combined" and eligible(s)}
    for s in signals:
        when = datetime.fromtimestamp(s.confirmed_ms/1000, timezone.utc)
        if not cfg["storage"]["console_utc"]:
            when = when.astimezone()
        print(f"\n[{s.source.upper()}] {s.symbol.upper()} {s.timeframe} | {NAMES[s.kind]} | {when.isoformat(timespec='seconds')}\n"
              f"  Цена Pivot: {fmt(s.price1)} -> {fmt(s.price2)} | Закрытие: {fmt(s.close)}\n"
              f"  RSI: {fmt(s.rsi1)} -> {fmt(s.rsi2)} | сейчас {fmt(s.confirmation_rsi)}\n"
              f"  MACD line: {fmt(s.macd1)} -> {fmt(s.macd2)} | сейчас {fmt(s.confirmation_macd)}\n"
              f"  Signal: {fmt(s.signal2)} | Histogram: {fmt(s.histogram2)} | источник: {s.macd_source}\n"
              f"  На подтверждении: Signal {fmt(s.confirmation_signal)} | Histogram {fmt(s.confirmation_histogram)}", flush=True)
        if eligible(s) and not (s.source != "combined" and n["combined_only_sound_on_match"] and
                                (s.kind, s.pivot1_ms, s.pivot2_ms) in matches):
            sounds.play(s.source)
