# ============================================================
# ЧАСТЬ 1. ИМПОРТЫ И ТЕСТОВЫЕ ДАННЫЕ
# ============================================================
import asyncio
import copy
import io
import json
import tempfile
import time
import unittest
import wave
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from divergence import Candle, Engine, Point, classify, is_pivot
from indicators import RSI, MACD
from main import Stream, InstanceLock
from notifications import sound_bytes, publish
from settings import load_config, validate
from storage import Store, DailyLog
from xt_api import closed_candles, select_symbols, rows, websocket_session

BASE = 1760000100000
STEP = 300000


def point(index, price, rsi, macd):
    return Point(Candle(BASE + index*STEP, price, price+2, price, price),
                 rsi, macd, macd/2, macd/2, index)


def sample_signals(cfg):
    return Engine("btc_usdt", "5m", cfg).compare("low", point(1, 100, 25, -5),
                                                  point(8, 90, 35, -2), point(11, 95, 40, -1))

# ============================================================
# ЧАСТЬ 2. МАТЕМАТИКА, PIVOT И СОВПАДЕНИЯ
# ============================================================
class MathTests(unittest.TestCase):
    def test_rsi(self):
        r = RSI(14)
        self.assertEqual([r.update(x) for x in range(1, 16)][-1], 100)
        r = RSI(14)
        self.assertEqual([r.update(x) for x in range(20, 5, -1)][-1], 0)
        r = RSI(14)
        self.assertEqual([r.update(10) for _ in range(15)][-1], 50)
        r = RSI(14)
        values = [44.34,44.09,44.15,43.61,44.33,44.83,45.10,45.42,45.84,46.08,45.89,46.03,45.61,46.28,46.28]
        self.assertAlmostEqual([r.update(x) for x in values][-1], 70.464135, places=5)

    def test_macd_linear(self):
        m = MACD(12,26,9)
        values = [m.update(x) for x in range(1, 101)]
        self.assertEqual(values[24], (None,None,None))
        self.assertAlmostEqual(values[25][0], 7)
        self.assertIsNone(values[32][1])
        self.assertAlmostEqual(values[33][1], 7)
        self.assertAlmostEqual(values[-1][2], 0)

    def test_all_four_kinds(self):
        for side,p2,v2,expected in [("low",90,2,"regular_bullish"),("low",110,-2,"hidden_bullish"),
                ("high",110,-2,"regular_bearish"),("high",90,2,"hidden_bearish")]:
            self.assertEqual(classify(side,100,p2,0,v2),expected)
        self.assertIsNone(classify("low",100,100,0,2))
        self.assertIsNone(classify("low",100,99,0,2,2))
        self.assertIsNone(classify("low",100,90,0,2,0,3))

    def test_pivot_and_plateau(self):
        self.assertTrue(is_pivot([point(j,p,1,1) for j,p in enumerate([3,2,1,2,3])],2,"low"))
        self.assertFalse(is_pivot([point(j,p,1,1) for j,p in enumerate([3,1,1,2,3])],2,"low"))
        self.assertTrue(is_pivot([point(j,p,1,1) for j,p in enumerate([1,2,3,2,1])],2,"high"))

    def test_combined_and_independent(self):
        cfg = load_config()
        self.assertEqual([s.source for s in sample_signals(cfg)], ["rsi","macd","combined"])
        cfg["indicators"]["rsi_enabled"] = False
        self.assertEqual([s.source for s in sample_signals(cfg)], ["macd"])
        cfg["indicators"]["rsi_enabled"] = True
        cfg["indicators"]["macd_enabled"] = False
        self.assertEqual([s.source for s in sample_signals(cfg)], ["rsi"])
        cfg["indicators"]["macd_enabled"] = True
        cfg["divergence"]["combined_enabled"] = False
        self.assertEqual([s.source for s in sample_signals(cfg)], ["rsi","macd"])

    def test_streaming_confirmation_no_duplicates_and_gap(self):
        cfg = load_config()
        cfg["divergence"].update(pivot_left=1,pivot_right=2,min_bars=3,max_bars=30)
        e = Engine("btc_usdt","5m",cfg)
        # Стабильный прогрев, затем два строгих минимума с изменяемыми закрытиями.
        for j in range(160):
            e.push(Candle(BASE+j*STEP,100,101,99,100))
        prices = [100,90,100,102,100,80,100,100]
        with patch.object(e, "compare", wraps=e.compare) as compare:
            for k,p in enumerate(prices[:-1],160):
                e.push(Candle(BASE+k*STEP,p,p+1,p-1,p))
            self.assertFalse(any(call.args[0]=="low" for call in compare.call_args_list))
            j=167
            e.push(Candle(BASE+j*STEP,100,101,99,100))
            lows=[call for call in compare.call_args_list if call.args[0]=="low"]
            self.assertEqual(len(lows),1)
            self.assertEqual(lows[0].args[2].index,165)
            self.assertEqual(lows[0].args[3].index,167)
            self.assertEqual(e.push(Candle(BASE+j*STEP,100,101,99,100)),[])
            self.assertEqual(e.push(Candle(BASE+(j+2)*STEP,100,101,99,100)),[])
            self.assertEqual(e.index,0)

# ============================================================
# ЧАСТЬ 3. REST, НАСТРОЙКИ И ХРАНЕНИЕ
# ============================================================
class DataTests(unittest.TestCase):
    def test_closed_only(self):
        data = [{"t": BASE+j*STEP,"o":"10","h":"12","l":"9","c":"11"} for j in range(3)]
        result=closed_candles(data[::-1]+[data[0]],"5m",BASE+2*STEP)
        self.assertEqual([x.time for x in result],[BASE,BASE+STEP])
        self.assertEqual(result[0].high,12)

    def test_pairs_and_turnover(self):
        cfg=load_config()
        contracts=[{"symbol":s,"quoteCoin":"USDT","contractType":"perpetual","tradeSwitch":True} for s in ("btc_usdt","eth_usdt","sol_usdt")]
        contracts.append({"symbol":"bad_usdt","quoteCoin":"USDT","contractType":"perpetual","tradeSwitch":False})
        self.assertEqual(select_symbols(contracts,[],cfg),["btc_usdt","eth_usdt","sol_usdt"])
        cfg["market"].update(mode="all",max_symbols=2)
        tickers=[{"s":s,"v":v,"a":100000-v} for s,v in [("btc_usdt",10),("eth_usdt",50),("sol_usdt",20),("bad_usdt",100)]]
        self.assertEqual(select_symbols(contracts,tickers,cfg),["eth_usdt","sol_usdt"])

    def test_response_and_config(self):
        self.assertEqual(rows({"returnCode":0,"result":{"items":[1]}}),[1])
        with self.assertRaises(ValueError): rows({"returnCode":1,"result":[]})
        cfg=load_config(); cfg["indicators"]["macd_fast"]=99
        with self.assertRaises(ValueError): validate(cfg)

    def test_sqlite_restart_and_retention(self):
        cfg=load_config(); signals=sample_signals(cfg)
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); store=Store(root)
            self.assertEqual(len(store.commit("btc_usdt","5m",BASE,signals)),3)
            store.close(); store=Store(root)
            self.assertEqual(store.watermark("btc_usdt","5m"),BASE)
            self.assertEqual(store.commit("btc_usdt","5m",BASE,signals),[])
            store.export(root/"history.csv")
            self.assertEqual(len((root/"history.csv").read_text(encoding="utf-8-sig").splitlines()),4)
            store.cleanup(7)
            self.assertEqual(store.db.execute("SELECT count(*) FROM signals").fetchone()[0],0)
            self.assertEqual(store.commit("btc_usdt","5m",BASE,signals),[])
            store.close()

    def test_restart_catchup_and_watermark(self):
        cfg=load_config()
        signals=sample_signals(cfg)
        last=signals[0].confirmed_ms-STEP
        with tempfile.TemporaryDirectory() as tmp:
            store=Store(Path(tmp))
            store.commit("btc_usdt","5m",last-STEP,[])
            stream=Stream(("btc_usdt","5m"),cfg,None,store,None)
            candle=Candle(last,100,101,99,100)
            def push(c):
                stream.engine.last=c.time
                return signals
            with patch.object(stream.engine,"push",side_effect=push), patch("main.now_ms",return_value=signals[0].confirmed_ms), patch("main.publish") as out:
                stream.apply([candle],bootstrap=True)
                self.assertEqual(len(out.call_args.args[0]),3)
                stream.engine.reset()
                stream.apply([candle],bootstrap=True)
                self.assertEqual(out.call_args.args[0],[])
            store.close()

    def test_log_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); today=datetime.now(timezone.utc).date()
            old=root/f"monitor-{today-timedelta(days=7)}.log"; old.touch()
            new=root/f"monitor-{today-timedelta(days=6)}.log"; new.touch()
            DailyLog(root,7)
            self.assertFalse(old.exists()); self.assertTrue(new.exists())

    def test_sound_volume(self):
        cfg=load_config(); sound=cfg["notifications"]["sounds"]["rsi"]
        with wave.open(io.BytesIO(sound_bytes(sound,0))) as f:
            self.assertEqual(set(f.readframes(f.getnframes())),{0})
        with wave.open(io.BytesIO(sound_bytes(sound,70))) as f:
            self.assertGreater(len(set(f.readframes(f.getnframes()))),1)

    def test_combined_sound_filter(self):
        cfg=load_config(); signals=sample_signals(cfg)
        class Fake:
            def __init__(self): self.played=[]
            def play(self,s): self.played.append(s)
        fake=Fake()
        with patch("builtins.print"):
            publish(signals,cfg,fake,signals[0].confirmed_ms)
            self.assertEqual(fake.played,["combined"])
            cfg["notifications"]["combined"]["regular_bullish"]=False
            fake.played=[]
            publish(signals,cfg,fake,signals[0].confirmed_ms)
            self.assertEqual(fake.played,["rsi","macd"])

    def test_bootstrap_no_historical_replay(self):
        cfg=load_config()
        with tempfile.TemporaryDirectory() as tmp:
            store=Store(Path(tmp)); stream=Stream(("btc_usdt","5m"),cfg,None,store,None)
            candles=[Candle(BASE+j*STEP,100,101,99,100) for j in range(300)]
            stream.apply(candles,bootstrap=True)
            self.assertEqual(store.watermark("btc_usdt","5m"),candles[-1].time)
            self.assertEqual(store.db.execute("SELECT count(*) FROM signals").fetchone()[0],0)
            store.close()

# ============================================================
# ЧАСТЬ 4. ЛОКАЛЬНЫЙ ИНТЕГРАЦИОННЫЙ ТЕСТ WEBSOCKET
# ============================================================
class WebsocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_compressed_session_and_heartbeat(self):
        from websockets.asyncio.server import serve
        cfg=load_config(); ready=asyncio.Event(); received=[]; heartbeat=asyncio.Event()
        async def handler(ws):
            async for raw in ws:
                if raw=="ping":
                    heartbeat.set(); await ws.send("pong"); continue
                msg=json.loads(raw)
                self.assertEqual(msg["params"],["kline@btc_usdt,5m"])
                await ws.send(json.dumps({"id":msg["id"],"code":0}))
                await ws.send(json.dumps({"event":"kline@btc_usdt,5m","data":{"t":BASE}}))
        def update(key,t): received.append((key,t)); ready.set()
        async with serve(handler,"127.0.0.1",0,compression="deflate") as server:
            port=server.sockets[0].getsockname()[1]
            task=asyncio.create_task(websocket_session([("btc_usdt","5m")],cfg["network"],update,url=f"ws://127.0.0.1:{port}"))
            try:
                await asyncio.wait_for(ready.wait(),3)
                await asyncio.wait_for(heartbeat.wait(),3)
                self.assertEqual(received,[(('btc_usdt','5m'),BASE)])
            finally:
                task.cancel(); await asyncio.gather(task,return_exceptions=True)

    async def test_reject_uncompressed_session(self):
        from websockets.asyncio.server import serve
        async def handler(ws): await ws.wait_closed()
        async with serve(handler,"127.0.0.1",0,compression=None) as server:
            port=server.sockets[0].getsockname()[1]
            with self.assertRaisesRegex(RuntimeError,"сжатие"):
                await websocket_session([("btc_usdt","5m")],load_config()["network"],lambda *_:None,url=f"ws://127.0.0.1:{port}")


if __name__ == "__main__":
    unittest.main()
