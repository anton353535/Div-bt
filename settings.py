# ============================================================
# ЧАСТЬ 1. ИМПОРТЫ И КОНСТАНТЫ
# ============================================================
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parent
TIMEFRAMES = {"5m": 300, "15m": 900, "30m": 1800, "1h": 3600,
              "4h": 14400, "1d": 86400}
KINDS = ("regular_bullish", "regular_bearish", "hidden_bullish", "hidden_bearish")
SOURCES = ("rsi", "macd", "combined")

# ============================================================
# ЧАСТЬ 2. ЗАГРУЗКА И ПРОВЕРКА НАСТРОЕК
# ============================================================
def normalize_symbol(value):
    """BTC, BTC/USDT и btc_usdt приводятся к имени контракта XT."""
    value = value.strip().lower().replace("/", "_").replace("-", "_")
    return value if "_" in value else value + "_usdt"


def load_config(path=ROOT / "config.json"):
    """Читает JSON и проверяет параметры до подключения к бирже."""
    with Path(path).open(encoding="utf-8-sig") as f:
        c = json.load(f)
    validate(c)
    return c


def validate(c):
    """Проверяет типы, диапазоны и взаимозависимые настройки."""
    def require(ok, name):
        if not ok:
            raise ValueError(f"Некорректная настройка: {name}")

    def number(obj, key, low, high, integer=True):
        v = obj[key]
        require(type(v) in ((int,) if integer else (int, float)) and
                math.isfinite(v) and low <= v <= high, key)

    def boolean(obj, key):
        require(type(obj[key]) is bool, key)

    m, i, d, n, net, s = (c[k] for k in ("market", "indicators", "divergence",
                                          "notifications", "network", "storage"))
    require(m["mode"] in ("custom", "all"), "market.mode")
    for key in ("symbols", "exclude"):
        require(isinstance(m[key], list) and all(isinstance(x, str) and x.strip()
                                                for x in m[key]), key)
    require(m["mode"] != "custom" or bool(m["symbols"]), "market.symbols")
    require(isinstance(m["timeframes"], list) and bool(m["timeframes"]) and
            all(x in TIMEFRAMES for x in m["timeframes"]) and
            len(set(m["timeframes"])) == len(m["timeframes"]), "market.timeframes")
    number(m, "max_symbols", 0, 10000)
    number(m, "min_turnover_usdt", 0, 1e15, False)
    number(m, "refresh_minutes", 1, 1440)
    for key in ("rsi_enabled", "macd_enabled"):
        boolean(i, key)
    require(i["rsi_enabled"] or i["macd_enabled"], "хотя бы один индикатор")
    for key in ("rsi_period", "macd_fast", "macd_slow", "macd_signal"):
        number(i, key, 2, 200)
    require(i["macd_fast"] < i["macd_slow"], "MACD fast < slow")
    require(i["macd_source"] in ("line", "histogram", "signal"), "macd_source")
    for key in ("pivot_left", "pivot_right"):
        number(d, key, 1, 30)
    number(d, "min_bars", 1, 500)
    number(d, "max_bars", d["min_bars"], 500)
    for key in ("min_price_change_percent", "min_rsi_change", "min_macd_change"):
        number(d, key, 0, 1e12, False)
    boolean(d, "combined_enabled")
    for key in ("enabled", "combined_only_sound_on_match"):
        boolean(n, key)
    number(n, "volume", 0, 100)
    number(n, "sound_queue_limit", 1, 10000)
    number(n, "max_alert_age_minutes", 1, 10080)
    for source in SOURCES:
        for kind in KINDS:
            boolean(n[source], kind)
        sound = n["sounds"][source]
        require(isinstance(sound["wav"], str), "sounds.wav")
        if sound["wav"]:
            require((ROOT / sound["wav"]).is_file(), f"sounds.{source}.wav")
        number(sound, "frequency_hz", 37, 10000)
        number(sound, "duration_ms", 50, 5000)
        number(sound, "repeat", 1, 10)
    number(net, "history_limit", 50, 1500)
    warmup = warmup_bars(c)
    require(net["history_limit"] >= warmup + d["max_bars"] + d["pivot_left"] +
            d["pivot_right"] + 2, "history_limit слишком мал для прогрева и Pivot")
    number(net, "requests_per_second", 0.1, 50, False)
    number(net, "http_concurrency", 1, 50)
    for key in ("http_timeout_seconds", "retry_seconds", "ws_reconnect_seconds"):
        number(net, key, 1, 600)
    number(net, "close_grace_seconds", 1, 120)
    number(net, "rest_fallback_seconds", 1, 120)
    number(net, "ws_channels_per_connection", 1, 200)
    number(net, "ws_subscribe_batch", 1, net["ws_channels_per_connection"])
    number(net, "ws_heartbeat_seconds", 1, 25)
    number(net, "ws_timeout_seconds", net["ws_heartbeat_seconds"] + 1, 300)
    number(s, "log_days", 1, 7)
    number(s, "signal_history_days", 1, 7)
    number(s, "catchup_minutes", 0, 10080)
    require(isinstance(s["directory"], str) and bool(s["directory"].strip()), "directory")
    require(s["log_level"] in ("DEBUG", "INFO", "WARNING", "ERROR"), "log_level")
    boolean(s, "console_utc")


def warmup_bars(c):
    """Консервативный прогрев Wilder/EMA; снижает эффект начального значения."""
    i = c["indicators"]
    return max(5 * i["rsi_period"], 5 * i["macd_slow"] + i["macd_signal"])
