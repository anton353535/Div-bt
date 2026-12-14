# ============================================================
# ЧАСТЬ 1. ИМПОРТЫ И ПУБЛИЧНЫЕ АДРЕСА XT FUTURES
# ============================================================
import asyncio
import json
import logging
import math
import time
from urllib.request import urlopen, Request
from urllib.parse import urlencode
from divergence import Candle
from settings import TIMEFRAMES, normalize_symbol

BASE = "https://fapi.xt.com"
WS = "wss://fstream.xt.com/ws/market"
SYMBOLS = "/future/market/v3/public/symbol/list"
TICKERS = "/future/market/v1/public/q/tickers"
KLINES = "/future/market/v1/public/q/kline"
log = logging.getLogger(__name__)

# ============================================================
# ЧАСТЬ 2. ПРОВЕРКА И НОРМАЛИЗАЦИЯ ДАННЫХ
# ============================================================
def rows(payload):
    """Проверяет ответ XT; ошибки API не считаются пустой историей."""
    if str(payload.get("returnCode")) != "0":
        raise ValueError(f"Ошибка XT: {str(payload)[:500]}")
    data = payload["result"]
    if isinstance(data, dict):
        data = next((data[k] for k in ("items", "data", "symbols") if k in data), None)
    if not isinstance(data, list):
        raise ValueError("XT: ожидался список result")
    return data


def timestamp(value):
    """Время открытия свечи; поддержка секунд и миллисекунд."""
    t = int(value)
    return t * 1000 if t < 10**12 else t


def closed_candles(data, timeframe, cutoff_ms):
    """Сортирует, удаляет дубликаты и исключает незакрытые свечи."""
    step = TIMEFRAMES[timeframe] * 1000
    unique = {}
    for r in data:
        if isinstance(r, dict):
            c = Candle(timestamp(r["t"]), *(float(r[k]) for k in ("o", "h", "l", "c")))
        else:
            c = Candle(timestamp(r[0]), *(float(x) for x in r[1:5]))
        if not all(math.isfinite(x) and x > 0 for x in (c.open, c.high, c.low, c.close)):
            raise ValueError("Некорректная цена свечи")
        if c.low > min(c.open, c.close) or c.high < max(c.open, c.close):
            raise ValueError("Некорректный диапазон OHLC")
        if c.time + step <= cutoff_ms:
            unique[c.time] = c
    return [unique[t] for t in sorted(unique)]


def select_symbols(contracts, tickers, cfg):
    """Выбирает активные USDT perpetual; рейтинг по обороту v в USDT."""
    market = cfg["market"]
    excluded = {normalize_symbol(s) for s in market["exclude"]}
    available = set()
    for r in contracts:
        symbol = str(r.get("symbol", "")).lower()
        if not symbol.endswith("_usdt") or r.get("quoteCoin", "USDT").upper() != "USDT":
            continue
        if str(r.get("contractType", "")).lower() not in ("perpetual", "perpetual_swap"):
            continue
        if r.get("tradeSwitch") in (False, "false", "False", "0") or str(r.get("state", "")).upper() in (
                "OFFLINE", "CLOSED", "DELISTED", "DISABLED", "INACTIVE", "SUSPENDED"):
            continue
        if symbol not in excluded:
            available.add(symbol)
    if market["mode"] == "custom":
        wanted = list(dict.fromkeys(normalize_symbol(s) for s in market["symbols"]))
        missing = [s for s in wanted if s not in available]
        if missing:
            log.warning("Недоступные/исключённые контракты: %s", ", ".join(missing))
        result = [s for s in wanted if s in available]
    else:
        turnover = {}
        for r in tickers:
            s = str(r.get("s", "")).lower()
            try:
                v = float(r.get("v", 0))
            except (TypeError, ValueError):
                continue
            if s in available and math.isfinite(v) and v >= market["min_turnover_usdt"]:
                turnover[s] = v
        if not turnover:
            raise RuntimeError("XT: нет пригодных данных оборота для рейтинга")
        # При нулевом пороге неизвестный оборот не исключает доступный контракт.
        if market["min_turnover_usdt"] == 0:
            for symbol in available:
                turnover.setdefault(symbol, -1)
        result = sorted(turnover, key=lambda s: (-turnover[s], s))
    if market["max_symbols"]:
        result = result[:market["max_symbols"]]
    if not result:
        raise RuntimeError("XT: нет подходящих контрактов; проверьте настройки и ответ API")
    return result

# ============================================================
# ЧАСТЬ 3. REST: ОБЩИЙ ЛИМИТ, ТАЙМАУТ И ЗАПРОСЫ
# ============================================================
class XT:
    def __init__(self, cfg):
        self.cfg = cfg
        self.net = cfg["network"]
        self.lock = asyncio.Lock()
        self.sem = asyncio.Semaphore(self.net["http_concurrency"])
        self.next_request = 0.0

    def _blocking_get(self, path, params):
        """Стандартный HTTPS-клиент Python, с проверкой TLS по умолчанию."""
        url = BASE + path + ("?" + urlencode(params) if params else "")
        request = Request(url, headers={"User-Agent": "XT-Divergence-Monitor/1.0", "Accept": "application/json"})
        with urlopen(request, timeout=self.net["http_timeout_seconds"]) as response:
            return rows(json.load(response))

    async def get(self, path, params=None):
        """Не блокирует event loop; регулирует старт всех HTTP-запросов."""
        async with self.sem:
            async with self.lock:
                await asyncio.sleep(max(0, self.next_request - time.monotonic()))
                self.next_request = time.monotonic() + 1 / self.net["requests_per_second"]
            return await asyncio.to_thread(self._blocking_get, path, params)

    async def symbols(self):
        contracts = await self.get(SYMBOLS)
        tickers = await self.get(TICKERS) if self.cfg["market"]["mode"] == "all" else []
        return select_symbols(contracts, tickers, self.cfg)

    async def candles(self, symbol, timeframe, limit):
        # Фиксируем время ДО запроса: ответ не может закрыть свечу задним числом.
        cutoff = int((time.time() - self.net["close_grace_seconds"]) * 1000)
        data = await self.get(KLINES, {"symbol": symbol, "interval": timeframe, "limit": limit})
        return closed_candles(data, timeframe, cutoff)

# ============================================================
# ЧАСТЬ 4. WEBSOCKET: СЖАТИЕ, ПОДПИСКИ, HEARTBEAT
# ============================================================
async def websocket_session(keys, net, on_update, *, url=WS):
    """Одна сессия; WS сообщает о новых свечах, REST подтверждает OHLC."""
    from websockets.asyncio.client import connect
    async with connect(url, compression="deflate", ping_interval=None,
                       open_timeout=net["http_timeout_seconds"], close_timeout=5) as ws:
        extensions = ws.response.headers.get("Sec-WebSocket-Extensions", "")
        if "permessage-deflate" not in extensions.lower():
            raise RuntimeError("XT WebSocket: сжатие не согласовано")
        log.info("WS: сжатие согласовано; каналов %d", len(keys))
        channels = {f"kline@{s},{tf}": (s, tf) for s, tf in keys}
        async def heartbeat():
            while True:
                await ws.send("ping")
                await asyncio.sleep(net["ws_heartbeat_seconds"])
        async def subscribe():
            topics = list(channels)
            batch = net["ws_subscribe_batch"]
            for k in range(0, len(topics), batch):
                await ws.send(json.dumps({"method": "SUBSCRIBE", "params": topics[k:k+batch], "id": str(k)}))
                await asyncio.sleep(0.2)
        async def receive():
            while True:
                raw = await asyncio.wait_for(ws.recv(), net["ws_timeout_seconds"])
                if raw in ("pong", b"pong"):
                    continue
                if raw in ("ping", b"ping"):
                    await ws.send("pong")
                    continue
                msg = json.loads(raw)
                if "code" in msg and str(msg["code"]) != "0":
                    raise RuntimeError(f"WS подписка отклонена: {msg}")
                key = channels.get(msg.get("event"))
                if key and isinstance(msg.get("data"), dict):
                    on_update(key, timestamp(msg["data"]["t"]))
        hb, sub, recv = (asyncio.create_task(f()) for f in (heartbeat, subscribe, receive))
        try:
            # subscribe завершается нормально; heartbeat/receive должны работать постоянно.
            await sub
            done, _ = await asyncio.wait((hb, recv), return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            for task in (hb, sub, recv):
                task.cancel()
            await asyncio.gather(hb, sub, recv, return_exceptions=True)


async def websocket_loop(keys, net, on_update):
    """Переподключение без остановки резервной REST-проверки."""
    while True:
        try:
            await websocket_session(keys, net, on_update)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("WS отключён (%d каналов): %s; REST продолжает работу", len(keys), exc)
        await asyncio.sleep(net["ws_reconnect_seconds"])
