# ============================================================
# ЧАСТЬ 1. ИМПОРТЫ И ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ
# ============================================================
import argparse
import asyncio
import logging
import sys
import time
from pathlib import Path
from settings import ROOT, TIMEFRAMES, load_config
from divergence import Engine
from xt_api import XT, websocket_loop, websocket_session
from storage import Store, setup_logging
from notifications import Sounds, publish

log = logging.getLogger(__name__)


def now_ms():
    return int(time.time() * 1000)


class InstanceLock:
    """Один монитор на каталог данных; блокировка ОС снимается при аварии."""
    def __init__(self, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.file = path.open("a+b")
        try:
            if sys.platform == "win32":
                import msvcrt
                self.file.seek(0, 2)
                if not self.file.tell():
                    self.file.write(b"0")
                    self.file.flush()
                self.file.seek(0)
                msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.file.close()
            raise RuntimeError("Другой экземпляр уже использует каталог данных") from None

    def close(self):
        self.file.close()

# ============================================================
# ЧАСТЬ 2. ЖИЗНЕННЫЙ ЦИКЛ ОДНОЙ ПАРЫ И ТАЙМФРЕЙМА
# ============================================================
class Stream:
    """REST — единственный источник финальных OHLC; WS ускоряет проверку."""
    def __init__(self, key, cfg, api, store, sounds):
        self.key = key
        self.cfg, self.api, self.store, self.sounds = cfg, api, store, sounds
        self.net = cfg["network"]
        self.engine = Engine(*key, cfg)
        self.wake = asyncio.Event()
        self.ws_open = 0
        self.step = TIMEFRAMES[key[1]] * 1000

    def on_ws(self, opened):
        """Изменение незакрытой свечи не запускает индикаторы."""
        if opened > self.ws_open:
            self.ws_open = opened
            self.wake.set()

    def apply(self, candles, bootstrap=False):
        """Восстанавливает индикаторы; новые сигналы фиксирует с watermark."""
        if not candles:
            raise RuntimeError("XT не вернул закрытых свечей")
        watermark = self.store.watermark(*self.key)
        catchup = self.cfg["storage"]["catchup_minutes"] * 60000
        floor = now_ms() - catchup
        # На первом запуске не озвучиваем и не сохраняем старые сигналы прогрева.
        first = watermark is None
        if bootstrap and watermark is not None and candles[0].time > watermark + self.step:
            log.warning("%s %s: история не покрывает весь перерыв; старые сигналы могли быть пропущены", *self.key)
        found = []
        for candle in candles:
            old = self.engine.last
            if old is not None and candle.time <= old:
                continue
            if old is not None and candle.time != old + self.step:
                log.warning("%s %s: разрыв истории, повторный прогрев", *self.key)
            signals = self.engine.push(candle)
            if (not bootstrap or not first) and (watermark is None or candle.time > watermark):
                found.extend(s for s in signals if not bootstrap or (catchup > 0 and s.confirmed_ms >= floor))
        if self.engine.last is None:
            raise RuntimeError("Не удалось построить состояние")
        if watermark is not None and self.engine.last < watermark:
            raise RuntimeError("REST отстаёт от сохранённой контрольной точки")
        new = self.store.commit(*self.key, self.engine.last, found)
        publish(new, self.cfg, self.sounds, now_ms())

    async def run(self):
        """Прогрев, ожидание закрытия, проверка и повтор после ошибок."""
        while True:
            try:
                bootstrap = self.engine.last is None
                if bootstrap:
                    history = await self.api.candles(*self.key, self.net["history_limit"])
                    self.apply(history, bootstrap=True)
                    log.debug("Готово: %s %s; свечей %d", *self.key, len(history))
                    if len(history) < self.net["history_limit"]:
                        log.debug("%s %s: XT вернул меньше запрошенной истории", *self.key)
                else:
                    # Последняя закрытая свеча открылась last; следующая закроется last+2*step.
                    boundary = self.engine.last + 2 * self.step
                    early = boundary + self.net["close_grace_seconds"] * 1000
                    fallback = early + self.net["rest_fallback_seconds"] * 1000
                    while True:
                        due = early if self.ws_open >= boundary else fallback
                        delay = (due - now_ms()) / 1000
                        if delay <= 0:
                            break
                        self.wake.clear()
                        try:
                            await asyncio.wait_for(self.wake.wait(), delay)
                        except TimeoutError:
                            pass
                    before = self.engine.last
                    # При задержке выбираем достаточно свечей для восстановления, в пределах API.
                    missing = max(1, (now_ms() - before) // self.step)
                    limit = min(self.net["history_limit"], max(5, missing + 3))
                    candles = await self.api.candles(*self.key, limit)
                    if not candles or candles[-1].time <= before:
                        await asyncio.sleep(self.net["retry_seconds"])
                        continue
                    if candles[0].time > before + self.step or any(
                            b.time != a.time + self.step for a, b in zip(candles, candles[1:])
                            if b.time > before):
                        # Полный запрос после разрыва даёт шанс восстановить контекст.
                        candles = await self.api.candles(*self.key, self.net["history_limit"])
                        if not candles or candles[-1].time <= before:
                            await asyncio.sleep(self.net["retry_seconds"])
                            continue
                        self.engine.reset()
                        self.apply(candles, bootstrap=True)
                    else:
                        self.apply(candles)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("%s %s: %s; повтор через %s сек", *self.key, exc, self.net["retry_seconds"])
                # Если запись в SQLite не удалась, повторно строим состояние из REST.
                self.engine.reset()
                await asyncio.sleep(self.net["retry_seconds"])

# ============================================================
# ЧАСТЬ 3. МЕНЕДЖЕР ПАР, WS-КАНАЛОВ И ОБСЛУЖИВАНИЯ
# ============================================================
class Monitor:
    def __init__(self, cfg, store, sounds, log_handler):
        self.cfg, self.store, self.sounds, self.log_handler = cfg, store, sounds, log_handler
        self.api = XT(cfg)
        self.streams = {}
        self.tasks = {}
        self.ws_tasks = []

    def on_ws(self, key, opened):
        stream = self.streams.get(key)
        if stream is not None:
            stream.on_ws(opened)

    async def refresh(self):
        """Пересматривает ликвидность; сохраняет работающие неизменившиеся пары."""
        symbols = await self.api.symbols()
        keys = [(s, tf) for s in symbols for tf in self.cfg["market"]["timeframes"]]
        if set(keys) == set(self.streams):
            return
        obsolete = [k for k in self.tasks if k not in keys]
        removed = [self.tasks.pop(k) for k in obsolete]
        for k in obsolete:
            self.streams.pop(k)
        for task in removed + self.ws_tasks:
            task.cancel()
        await asyncio.gather(*removed, *self.ws_tasks, return_exceptions=True)
        for key in keys:
            if key not in self.streams:
                stream = Stream(key, self.cfg, self.api, self.store, self.sounds)
                self.streams[key] = stream
                self.tasks[key] = asyncio.create_task(stream.run())
        net = self.cfg["network"]
        size = net["ws_channels_per_connection"]
        self.ws_tasks = [asyncio.create_task(websocket_loop(keys[j:j+size], net, self.on_ws))
                         for j in range(0, len(keys), size)]
        log.info("Мониторинг: %d пар, %d потоков, %d WS-соединений. Прогрев по REST...",
                 len(symbols), len(keys), len(self.ws_tasks))
        log.info("Пары: %s", ", ".join(symbols))

    async def run(self):
        """Периодически обновляет список и чистит историю даже без сигналов."""
        next_refresh = 0
        try:
            while True:
                if time.monotonic() >= next_refresh:
                    try:
                        await self.refresh()
                        next_refresh = time.monotonic() + self.cfg["market"]["refresh_minutes"] * 60
                    except Exception as exc:
                        log.warning("Список пар не обновлён: %s", exc)
                        next_refresh = time.monotonic() + self.cfg["network"]["retry_seconds"]
                self.store.cleanup(self.cfg["storage"]["signal_history_days"])
                self.log_handler.cleanup()
                await asyncio.sleep(min(60, max(1, next_refresh - time.monotonic())))
        finally:
            tasks = list(self.tasks.values()) + self.ws_tasks
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

# ============================================================
# ЧАСТЬ 4. ДИАГНОСТИКА, ЭКСПОРТ И ТОЧКА ВХОДА
# ============================================================
async def check_xt(cfg):
    """Проверяет реальные REST и WS сжатие/поток без создания сигналов."""
    api = XT(cfg)
    symbols = await api.symbols()
    print(f"REST: найдено пар {len(symbols)}; пример {symbols[0]}")
    for tf in cfg["market"]["timeframes"]:
        candles = await api.candles(symbols[0], tf, 5)
        if not candles:
            raise RuntimeError(f"Нет закрытых свечей {tf}")
        print(f"REST {tf}: {len(candles)} свечей, последняя цена {candles[-1].close}")
    event = asyncio.Event()
    def receive(key, opened):
        print(f"WS: получена свеча {key} {opened}")
        event.set()
    task = asyncio.create_task(websocket_session([(symbols[0], cfg["market"]["timeframes"][0])], cfg["network"], receive))
    waiter = asyncio.create_task(event.wait())
    try:
        done, _ = await asyncio.wait((task, waiter), timeout=cfg["network"]["ws_timeout_seconds"], return_when=asyncio.FIRST_COMPLETED)
        if task in done:
            task.result()
        if not event.is_set():
            raise TimeoutError("WS: свеча не получена")
        print("Проверка XT успешна (REST + сжатый WS).")
    finally:
        for t in (task, waiter):
            t.cancel()
        await asyncio.gather(task, waiter, return_exceptions=True)


def main():
    parser = argparse.ArgumentParser(description="XT Futures Divergence Monitor")
    parser.add_argument("--config", default=str(ROOT / "config.json"))
    parser.add_argument("--check-xt", action="store_true", help="Проверка подключения XT")
    parser.add_argument("--check-config", action="store_true", help="Проверка JSON и звуков")
    parser.add_argument("--test-sound", action="store_true", help="Проверка трёх звуков Windows")
    parser.add_argument("--export", metavar="CSV", help="Экспорт истории SQLite")
    args = parser.parse_args()
    cfg = load_config(args.config)
    if args.check_config:
        from notifications import sound_bytes
        from importlib.metadata import version
        for sound in cfg["notifications"]["sounds"].values():
            sound_bytes(sound, cfg["notifications"]["volume"])
        print(f"Конфиг OK; Python {sys.version.split()[0]}; websockets {version('websockets')}")
        return
    if args.test_sound:
        import winsound
        from notifications import sound_bytes
        n = cfg["notifications"]
        for key, sound in n["sounds"].items():
            print(f"Тест: {key}")
            for _ in range(sound["repeat"]):
                winsound.PlaySound(sound_bytes(sound, n["volume"]), winsound.SND_MEMORY)
        return
    directory = ROOT / cfg["storage"]["directory"]
    handler = setup_logging(directory, cfg["storage"])
    if args.check_xt:
        asyncio.run(check_xt(cfg))
        return
    if args.export:
        store = Store(directory)
        try:
            store.export(args.export)
            print(f"История экспортирована: {args.export}")
        finally:
            store.close()
        return
    lock = InstanceLock(directory / "monitor.lock")
    try:
        store = Store(directory)
        try:
            sounds = Sounds(cfg["notifications"])
            asyncio.run(Monitor(cfg, store, sounds, handler).run())
        finally:
            store.close()
    finally:
        lock.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Монитор остановлен.")
    except Exception as exc:
        print(f"Ошибка: {exc}", file=sys.stderr)
        sys.exit(1)
