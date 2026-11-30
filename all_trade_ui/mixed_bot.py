"""Run the independently published Mixed v2 paper engine in its own Python process."""
from datetime import datetime
import json
import logging
import os
from pathlib import Path
import subprocess
import sys


MIXED_BOT_ID = "new_mixed_bot"
_FIELDS = (
    "enabled", "status", "initial_wallet", "wallet", "day_pnl", "day_peak_pnl", "day_trough_pnl",
    "trade_count", "win_count", "loss_count", "loss_streak", "current_trade", "trades_history", "radar",
)
def _export(bot):
    return {**{field: getattr(bot, field) for field in _FIELDS},
            "last_exit_time": bot.last_exit_time.isoformat() if bot.last_exit_time else None}


def _apply(bot, state):
    for field in _FIELDS:
        setattr(bot, field, state[field])
    last_exit = state.get("last_exit_time")
    bot.last_exit_time = datetime.fromisoformat(last_exit) if last_exit else None


def _bot_root():
    ui_root = Path(__file__).resolve().parents[1]
    configured = os.environ.get("MIXED_BOT_ROOT")
    candidates = (
        (Path(configured).expanduser(),) if configured else (
            ui_root / "new mixed bot",
            ui_root.parent / "antigravity" / "new mixed bot",
            ui_root.parent / "antigravity-publish" / "new mixed bot",
        )
    )
    for candidate in candidates:
        if (candidate / "dashboard_integration.py").is_file():
            return candidate.resolve()
    raise FileNotFoundError("Set MIXED_BOT_ROOT to the published New Mixed Bot folder in Antigravity")


def _worker(root):
    sys.path[:0] = [str(root / "Live-UI"), str(root)]
    from dashboard_integration import BOT_ID, IntegratedHub

    bot = None
    for line in sys.stdin:
        try:
            request = json.loads(line)
            state = request["state"]
            if bot is None:
                bot = IntegratedHub(initial_wallet=state["initial_wallet"], mode="mixed").bots[BOT_ID]
                bot.bot_id, bot.name = MIXED_BOT_ID, "New Mixed Bot"
            _apply(bot, state)
            if request["cmd"] == "exit":
                changed = bot.force_exit_trade(request["reason"]) is not None
            else:
                ctx = request["ctx"]
                for field in ("now_dt", "sim_dt"):
                    if ctx.get(field):
                        ctx[field] = datetime.fromisoformat(ctx[field])
                changed = bot.process_market_tick(ctx)
            response = {"state": _export(bot), "changed": changed, "pending": bot.pending_symbols()}
        except Exception as exc:
            response = {"error": f"{type(exc).__name__}: {exc}"}
        print(json.dumps(response), flush=True)


if __name__ == "__main__":
    _worker(Path(sys.argv[1]))
else:
    from .bot_engine import SingleBot

    class MixedBot(SingleBot):
        def __init__(self, wallet):
            super().__init__(MIXED_BOT_ID, "New Mixed Bot", "51.1 Mixed v2", {"target_delta": .65},
                             wallet, auto_start=False)
            self.enabled = False
            self.status = "STOPPED"
            self.pending_option_keys = ()
            self._worker = None

        def _request(self, command, **data):
            try:
                if self._worker is None or self._worker.poll() is not None:
                    self.close_worker()
                    self._worker = subprocess.Popen(
                        [sys.executable, "-B", str(Path(__file__).resolve()), str(_bot_root())],
                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8",
                        # The UI authenticates the shared feed. The worker only evaluates ticks.
                        env={**os.environ, "PYTHONIOENCODING": "utf-8", "UPSTOX_ACCESS_TOKEN": ""},
                        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                    )
                request = {"cmd": command, "state": _export(self), **data}
                self._worker.stdin.write(json.dumps(request) + "\n")
                self._worker.stdin.flush()
                response = json.loads(self._worker.stdout.readline())
                if "error" in response:
                    raise RuntimeError(response["error"])
                _apply(self, response["state"])
                self.pending_option_keys = tuple(tuple(key) for key in response["pending"])
                return bool(response["changed"])
            except (OSError, ValueError, RuntimeError) as exc:
                logging.getLogger(__name__).warning("New Mixed Bot worker: %s", exc)
                self.status = "WAIT_EXIT" if self.current_trade else "WAIT_DATA"
                self.radar = {**self.radar, "status": "New Mixed Bot worker unavailable", "notes": str(exc)}
                return False

        def process_market_tick(self, ctx):
            if self.status == "KILLED":
                return False
            if ctx.get("feed_error") and not self.current_trade:
                self.status = "WAIT_DATA"
                self.radar = {**self.radar, "status": ctx["market_status"], "notes": ctx["feed_error"]}
                return False
            payload = {key: value.isoformat() if isinstance(value, datetime) else value
                       for key, value in ctx.items()}
            return self._request("tick", ctx=payload)

        def force_exit_trade(self, reason="MANUAL_KILL_SWITCH", exit_time=None):
            with self._state_lock:
                if self.current_trade and self._worker and self._request("exit", reason=reason):
                    return self.trades_history[0]
                if self.current_trade:
                    self.status = "WAIT_EXIT"
                    self.radar = {**self.radar, "status": "Exit needs fresh quotes for every leg"}
                return None

        def reset_wallet(self, amount):
            if self.current_trade is None:
                super().reset_wallet(amount)

        def terminate(self, reason="BOT_TERMINATED"):
            with self._state_lock:
                if self.current_trade and self.force_exit_trade(reason) is None:
                    return False
                self.enabled = False
            super().terminate(reason)
            self.close_worker()
            self.pending_option_keys = ()
            return True

        def close_worker(self):
            with self._state_lock:
                worker, self._worker = self._worker, None
                if worker is not None:
                    worker.stdin.close()
                    try:
                        worker.wait(timeout=1)
                    except subprocess.TimeoutExpired:
                        worker.kill()
                        worker.wait()
                    finally:
                        worker.stdout.close()
