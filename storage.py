# ============================================================
# ЧАСТЬ 1. ИМПОРТЫ И ТЕХНИЧЕСКИЕ ЛОГИ
# ============================================================
import csv
import json
import logging
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path


class DailyLog(logging.Handler):
    """Отдельный UTF-8 файл на день UTC; очистка по календарным дням."""
    def __init__(self, directory, days):
        super().__init__()
        self.directory, self.days = directory, days
        directory.mkdir(parents=True, exist_ok=True)
        self.day = None
        self.cleanup()

    def cleanup(self):
        today = datetime.now(timezone.utc).date()
        for p in self.directory.glob("monitor-????-??-??.log"):
            try:
                day = datetime.strptime(p.stem[8:], "%Y-%m-%d").date()
                if (today - day).days >= self.days:
                    p.unlink()
            except (ValueError, OSError):
                pass
        self.day = today

    def emit(self, record):
        try:
            today = datetime.now(timezone.utc).date()
            if today != self.day:
                self.cleanup()
            with (self.directory / f"monitor-{today}.log").open("a", encoding="utf-8") as f:
                f.write(self.format(record) + "\n")
        except Exception:
            self.handleError(record)


def setup_logging(directory, cfg):
    """Технические сообщения в консоль и отдельные дневные файлы."""
    handler = DailyLog(directory / "logs", cfg["log_days"])
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    if cfg["console_utc"]:
        fmt.converter = time.gmtime
    handler.setFormatter(fmt)
    console = logging.StreamHandler()
    console.setFormatter(fmt)
    logging.basicConfig(level=cfg["log_level"], handlers=[handler, console], force=True)
    return handler

# ============================================================
# ЧАСТЬ 2. SQLITE: ИСТОРИЯ, ДЕДУПЛИКАЦИЯ, КОНТРОЛЬНАЯ ТОЧКА
# ============================================================
class Store:
    """Сигналы и watermark записываются атомарно до звука (at-most-once)."""
    def __init__(self, directory):
        directory.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(directory / "signals.sqlite3", timeout=20)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS seen (id TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS signals (id TEXT PRIMARY KEY, confirmed_ms INTEGER NOT NULL, payload TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS signal_time ON signals(confirmed_ms);
            CREATE TABLE IF NOT EXISTS progress (symbol TEXT, timeframe TEXT, last_ms INTEGER NOT NULL,
                PRIMARY KEY(symbol, timeframe));
        ''')

    def watermark(self, symbol, timeframe):
        row = self.db.execute("SELECT last_ms FROM progress WHERE symbol=? AND timeframe=?", (symbol, timeframe)).fetchone()
        return row[0] if row else None

    def commit(self, symbol, timeframe, last, signals):
        """Возвращает только новые записи; дубликаты не звучат и после рестарта."""
        new = []
        with self.db:
            for signal in signals:
                cursor = self.db.execute("INSERT OR IGNORE INTO seen VALUES (?)", (signal.key,))
                if cursor.rowcount:
                    self.db.execute("INSERT INTO signals VALUES (?,?,?)", (signal.key, signal.confirmed_ms,
                                    json.dumps(signal.as_dict(), ensure_ascii=False)))
                    new.append(signal)
            self.db.execute('''INSERT INTO progress VALUES (?,?,?) ON CONFLICT(symbol,timeframe)
                DO UPDATE SET last_ms=max(last_ms, excluded.last_ms)''', (symbol, timeframe, last))
        return new

    def cleanup(self, days):
        """История удаляется; компактные ключи seen остаются для защиты от повторов."""
        with self.db:
            self.db.execute("DELETE FROM signals WHERE confirmed_ms < ?", (int((time.time()-days*86400)*1000),))

    def export(self, path):
        """Экспорт текущей истории в CSV с BOM для Windows/Excel."""
        from divergence import Signal
        from dataclasses import fields
        names = [f.name for f in fields(Signal)]
        with Path(path).open("w", encoding="utf-8-sig", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=names + ["confirmed_utc"])
            writer.writeheader()
            for (payload,) in self.db.execute("SELECT payload FROM signals ORDER BY confirmed_ms"):
                row = json.loads(payload)
                row["confirmed_utc"] = datetime.fromtimestamp(row["confirmed_ms"]/1000, timezone.utc).isoformat()
                writer.writerow(row)

    def close(self):
        self.db.close()
