"""Offline checks for the Mixed bot's shared UI feed and paper lifecycle."""
from datetime import datetime, timedelta
from types import SimpleNamespace
import unittest
from unittest.mock import patch

try:
    from . import bot_engine, market_feed
    from .config import IST, LOT_SIZE
    from .mixed_bot import LIVE_UI_OWNER
except ImportError:
    from all_trade_ui import bot_engine, market_feed
    from all_trade_ui.config import IST, LOT_SIZE
    from all_trade_ui.mixed_bot import LIVE_UI_OWNER


class MixedBotCompatibility(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 11, 30, 10, 30, tzinfo=IST)
        self.expiry = "2026-12-01"
        self.symbol = "NSE_FO|fixture"
        self.hub = bot_engine.BotEngineHub(start_paused=True)
        self.addCleanup(self.hub.shutdown)
        self.bot = self.hub.bots["new_mixed_bot"]
        self.bot.start()
        self.feed = market_feed.MarketFeed(enable_ws=False, auto_connect=False)
        self.feed.active_expiry = self.expiry
        self.feed.key_to_option[self.symbol] = (25350, "CE")
        self.feed._contract_meta[self.symbol] = {"expiry": self.expiry, "lot_size": LOT_SIZE, "tick_size": 5}
        self.features = {
            "price": 25364, "st5m_dir": 1, "e9": 25353, "e21": 25350, "eff_5m": .55,
            "esep_5m": .7, "roc3": .001, "rsi14": 64, "don10_hi": 25358, "today_bars_count": 40,
        }

    def update(self, **overrides):
        snapshot = {**self.feed.get_snapshot(), "spot": 25364, "status": "NORMAL_OPEN",
                    "is_open": True, "features": self.features, **overrides}
        self.hub.update_market_cycle(snapshot)

    def poll_rest(self, price, quantity=2 * LOT_SIZE):
        response = SimpleNamespace(status_code=200, json=lambda: {"data": {"NSE_FO:fixture": {
            "instrument_token": self.symbol, "last_price": price,
            "timestamp": self.now.isoformat(), "last_trade_time": str(int(self.now.timestamp() * 1000)),
            "depth": {"buy": [{"price": price - 1, "quantity": quantity}],
                      "sell": [{"price": price, "quantity": quantity}]},
        }}})
        self.feed.live_data_enabled = True
        with (patch.object(market_feed, "UPSTOX_ACCESS_TOKEN", "offline"),
              patch.object(self.feed.http, "get", return_value=response)):
            self.feed.poll_market_quotes()

    def ws_quote(self, *, now=None):
        stamp = str(int((now or self.now).timestamp() * 1000))
        event = {
            "currentTs": stamp, "feeds": {self.symbol: {"firstLevelWithGreeks": {
                "ltpc": {"ltp": 100, "ltt": stamp},
                "iv": .20, "optionGreeks": {"delta": .65},
                "firstDepth": {"bidP": 99, "askP": 100, "bidQ": str(LOT_SIZE), "askQ": str(LOT_SIZE)},
            }}},
        }
        self.feed._handle_ws_message(event)

    def test_chart_replay_uses_existing_51_1_and_restores_live_state(self):
        original = self.hub.bots["bot_51_1"]
        original.start()
        self.bot.last_exit_time = original.last_exit_time = self.now - timedelta(minutes=5)
        self.hub.enter_replay_mode()
        self.update(simulation=True, sim_timestamp=self.now.isoformat())
        self.assertIsNotNone(self.bot.current_trade)
        self.assertEqual(self.bot.current_trade["entry_price"], original.current_trade["entry_price"])
        self.assertEqual(self.bot.current_trade["position_owner"], LIVE_UI_OWNER)
        self.assertEqual(self.bot.current_trade["qty"], LOT_SIZE)
        self.update(simulation=True, replay_final=True,
                    sim_timestamp=self.now.replace(hour=15, minute=18).isoformat())
        self.assertIsNone(self.bot.current_trade)
        self.assertEqual(self.bot.trades_history[0]["exit_reason"], "REPLAY_SESSION_END")
        self.hub.exit_replay_mode()
        self.assertEqual(self.bot.trade_count, 0)
        self.assertEqual(self.bot.last_exit_time, self.now - timedelta(minutes=5))

    def test_rest_depth_opens_and_closes_on_shared_paper_path(self):
        with patch.object(bot_engine, "datetime", wraps=datetime) as clock:
            self.poll_rest(100)
            clock.now.return_value = self.now
            self.update(feed_error=None)
            self.assertEqual(self.bot.current_trade["entry_price"], 100)
            self.assertEqual(self.bot.current_trade["position_owner"], LIVE_UI_OWNER)
            self.now += timedelta(seconds=30)
            clock.now.return_value = self.now
            self.ws_quote(now=self.now)
            self.poll_rest(180)
            self.update(feed_error=None)
        self.assertIsNone(self.bot.current_trade)
        self.assertEqual(self.bot.trades_history[0]["exit_reason"], "TARGET_HIT")
        self.assertEqual(self.bot.trades_history[0]["exit_price"], 179)

    def test_live_greeks_route_to_mixed_and_worker_error_can_fall_back(self):
        self.ws_quote()
        raw = self.feed.get_snapshot()["option_chain"]["25350_CE"]["research_quote"]
        self.assertEqual(raw["greeks_time"], self.now.isoformat())
        with (patch.object(bot_engine, "datetime", wraps=datetime) as clock,
              patch.object(self.bot, "_mixed_tick", return_value=False) as specialist):
            clock.now.return_value = self.now
            self.update()
            specialist.assert_called_once()
            self.assertIsNone(self.bot.current_trade)
            specialist.return_value = None
            self.update()
            self.assertEqual(self.bot.current_trade["position_owner"], LIVE_UI_OWNER)

    def test_stale_or_insufficient_depth_cannot_open_a_fallback_trade(self):
        with (patch.object(bot_engine, "datetime", wraps=datetime) as clock,
              patch.object(self.bot, "_mixed_tick", return_value=None)):
            self.poll_rest(100, quantity=LOT_SIZE - 1)
            clock.now.return_value = self.now
            self.update(feed_error=None)
            self.assertIsNone(self.bot.current_trade)
            self.poll_rest(100)
            clock.now.return_value = self.now + timedelta(seconds=6)
            self.update(feed_error=None)
            self.assertIsNone(self.bot.current_trade)


if __name__ == "__main__":
    unittest.main()
