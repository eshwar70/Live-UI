# Live UI

Live UI displays the positions, trade history and decisions reported by each bot.
The viewer runs without Upstox credentials. The bot processes own their strategy,
market data, orders, wallet and session files independently of the viewer.

```bash
./all_trade_ui/start_ui.sh
```

You can also double-click `Run_ALL_Trade_UI.command`. The viewer listens at
[http://127.0.0.1:8888](http://127.0.0.1:8888). If a legacy session is still using
that port, start the viewer on another port with `./all_trade_ui/start_ui.sh --port 8889`.

**Current trade** shows the bot's reported open positions. A separate setup
panel appears when a bot publishes a nonempty `pending` value. Both show the
reported contract, expiry, entry, exit, target and stop-loss fields when
available, including contract details for individual legs. A bot can also
report its entry conditions before it picks a contract. **Live** refreshes the
reports immediately, and **Visible Bots** shows or hides cards.

The card switch starts or terminates a configured standalone runner. **Start All**
and **Stop All** apply to configured runners, and **Restart** restarts running
runners with their existing state files. **Kill** force-terminates the selected
runner. These controls manage only processes started by this dashboard instance.
Use one launcher per bot so two processes do not share the same state file.

**Set Wallet**, **Reset**, and **Replay** open a separate, initially paused
paper arena. Install `requirements.txt` in the dashboard's Python environment
to use it. It opens under `/paper/` on the dashboard URL, so both views work
through the same SSH tunnel. The arena itself uses a loopback port that can
be changed with `--paper-port` if needed. Historical replay requires the paper
arena's Upstox setup.

## Bot state files

Four standalone paper runners publish `practice_state.json` directly. The
dashboard discovers these scripts at the listed sibling paths when it starts.
Each runner uses its own configuration and requires its own normal Upstox setup.
Winner 51 and 51.1 also require a current-session `nifty_membership.json`.
Champion Omega refreshes that file in its own runner.

| Bot | Runner command | State path relative to `live-ui` |
|---|---|---|
| Winner 51 | `python3 "../winner of 51/winner_51_bot.py" run` | `../winner of 51/run_session/practice_state.json` |
| 51.1 | `python3 ../51.1/winner_51_1_bot.py run` | `../51.1/run_session/practice_state.json` |
| Chad 25 | `python3 "../chad 25/bot.py" run --output "../chad 25/live_run_bot_25_chand_4l_f14k_l2500_t70_tr52"` | `../chad 25/live_run_bot_25_chand_4l_f14k_l2500_t70_tr52/practice_state.json` |
| Champion Omega | `python3 ../champion_omega/champion_bot.py run` | `../champion_omega/champion_live_run/practice_state.json` |

Gravitas, Shock Adaptive Lock, Shock Adaptive Focused and New Mixed Bot have
cards that wait for native reports. The local Gravitas live command is an
initialization check, the Shock checkout runs replays, and this setup has no
standalone New Mixed Bot publisher. If you have a separate runner for one of
these bots, have it publish to `bot_state/<bot-id>.json` or point the viewer at
its existing state file with a source manifest. Its card shows the expected path.

For a manifest, keys are bot IDs and relative paths resolve from the manifest
location. Use `practice_state` for the standalone runners' schema and `snapshot`
for a bot that reports an array of positions. New IDs create additional cards.
Set `command` to the runner's foreground command as an array of arguments, and
set `cwd` to its working directory. The dashboard executes it directly. If you
override a report path, supply the matching runner command as well to manage it.

```json
{
  "chad_25": {"path": "/path/to/chad-live/practice_state.json", "format": "practice_state"},
  "my_bot": {
    "name": "My Bot",
    "path": "my-bot/state.json",
    "format": "snapshot",
    "cwd": "my-bot",
    "command": ["python3", "my_bot.py", "run"]
  }
}
```

Start with `./all_trade_ui/start_ui.sh --sources /path/to/sources.json`.
For `snapshot` files, publish `positions` and `trades` as arrays of objects.
Optional fields are `status`, `updated_at` (ISO 8601), `day`, `cash`, `equity`,
`pending`, `last_decision`, `conditions`, and `scenarios`. For a position,
pending option, closed trade or individual leg, report `symbol` or
`instrument_key`, `strike`, `kind`, and `expiry` as available. Price fields
include `entry_price`, `exit_price`, `target_price`, `stop_loss`, and
`trailing_sl`. Position and trade records can include any bot-specific fields,
including a `legs` array.

Report a checklist as `conditions` on the snapshot or on a particular pending
option. Each row can include `name`, `current`, `required`, and a boolean
`met`. Named `scenarios` can also include their own `conditions` arrays.
The dashboard shows the bot's reported match state, including when that state
is missing. It does not evaluate conditions or use them to gate a runner.
Replace snapshots atomically from the bot
process. The viewer uses the bot's own report time and labels historical
positions as reported snapshot data.

<details>
<summary>Legacy integrated paper arena documentation</summary>

The optional `--legacy-arena` mode runs the old simulated trading engine and
its controls. It is separate from the standalone bot dashboard.

## Built-In Trading Bots

| Slot | Bot ID | Name | Strategy / Family |
|---|---|---|---|
| 1 | `winner_51` | **Winner 51** | `Chennai_WideRunner_32 [g]` |
| 2 | `bot_51_1` | **51.1** | `Uncapped Profit Runner` |
| 3 | `chad_25` | **Chad 25** | `Chandelier Compounding 4L` |
| 4 | `live_trading_bot` | **Live Trading Bot** | `Gravitas Capital Shield` |
| 5 | `champion_omega` | **Champion Omega** | `Apex Omega Prime [0.4-omega]` (VIX-tier + Profit Ratchet) |
| 6 | `shock_adaptive_lock` | **Shock Adaptive Lock** | Adaptive Lock |
| 7 | `new_mixed_bot` | **New Mixed Bot** | 51.1 Mixed v2 with nine scenario policies |

## Key Features

- **Low-Latency Live Data:** Upstox Market Data Feed V3 WebSocket with dead-socket recovery and REST polling fallback.
- **Instant Dashboard Updates:** Push SSE stream (`TCP_NODELAY`, lightweight `: keepalive` heartbeats, and `requestAnimationFrame` DOM diffing).
- **Dynamic Arena Grid:** Hides `OFF` bots cleanly, scales `3x2` for up to 6 active bots, and expands to `4x2` when 7+ active bots are enabled.
- **Individual & Global Controls:** Independent per-bot Start/Stop (`enabled`), Restart/Reset, and Kill switches, plus configurable starting wallet (`Rs 50,000` default).
- **Time-Lapse Practice Replay:** Replays historical Nifty 50 sessions rapidly without disturbing live session state, then summarizes completed trades at the end of replay.
- **End-of-Day Archiving:** Saves full per-bot summaries, reset rounds, and unified session CSVs into `arena- YYYY-MM-DD/` via the UI or `POST /api/save_arena_archive`.

## Quick Start

1. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```
2. **Configure your Upstox Access Token:**
   ```bash
   cp .env.example .env
   # Edit .env and set UPSTOX_ACCESS_TOKEN=<your_token>
   ```
   *(Never commit `.env` or live session state files — both are listed in [`.gitignore`](./.gitignore).)*
3. **Launch the UI:**
   ```bash
   ./all_trade_ui/start_ui.sh --legacy-arena
   # or:
   python3 -m all_trade_ui.run --legacy-arena --port 8888
   ```
   Open [http://localhost:8888](http://localhost:8888) in your browser.

## New Mixed Bot

New Mixed Bot uses the same Upstox connection as the other Live UI bots.
Keep your existing `UPSTOX_ACCESS_TOKEN` in the Live UI `.env` or environment.
The paper worker receives option quotes from the shared feed and needs no
separate token. Restart Live UI after changing the token.

A sibling checkout named `antigravity` or `antigravity-publish` is discovered
automatically. For another location, set `MIXED_BOT_ROOT` to the
[published New Mixed Bot folder](https://github.com/eshwar70/antigravity/tree/1da660b86aacaf16ca77e7e55e4ac8bebc2d7410/new%20mixed%20bot).
The bot starts off in a fresh session. Chart replay uses the Live UI 51.1
paper strategy with one lot. Live entries use Mixed v2 when the specialist
engine and fresh market depth and Greeks are available. When those specialist
inputs are incomplete, fresh sized quotes from the shared feed support
one-lot 51.1 paper trades. The bot card shows when this fallback is in use.
Use the published bot's offline replay to test the nine specialist policies.

Start a localhost preview with every bot off and a separate in-memory session
using `python -m all_trade_ui.run --review --port 8888`.

## Adding New Bots (`bots/`)

Drop any new bot JSON configuration into the [`bots/`](./bots/README.md) folder to include it automatically in the dashboard on startup:

```bash
cp bots/_template_bot.json.example bots/my_new_bot.json
# Edit bot_id, name, family, enabled, and cfg
```

- Up to 6 active bots use the standard **3x2** layout; enabling a 7th+ bot automatically switches the dashboard to **4x2**.
- For hot-adding a bot without restarting the server, `POST` the same JSON payload to `/api/add_bot`.
- See [`bots/README.md`](./bots/README.md) and [`bots/_template_bot.json.example`](./bots/_template_bot.json.example) for the full configuration reference.

## Project Layout

```text
live-ui/
├── bots/                         # Drop custom *.json bot definitions here
│   ├── README.md                 # Schema & usage guide for custom bots
│   └── _template_bot.json.example
├── all_trade_ui/
│   ├── __init__.py
│   ├── config.py                 # Loads UPSTOX_ACCESS_TOKEN from env / .env
│   ├── indicators.py             # Option pricing & market indicator helpers
│   ├── market_feed.py            # Upstox V3 WebSocket, REST fallback & replay
│   ├── bot_engine.py             # Multi-bot engine, VIX regimes & bots/ loader
│   ├── server.py                 # HTTP API + SSE broadcaster
│   ├── run.py                    # CLI launcher
│   ├── start_ui.sh
│   ├── test_ui.py                # Unit & integration test suite
│   └── templates/index.html      # Live Arena dashboard UI
├── .env.example
├── .gitignore
├── requirements.txt
└── Run_ALL_Trade_UI.command
```

## Running Tests

```bash
python3 -m py_compile all_trade_ui/*.py
python3 all_trade_ui/test_ui.py
```

</details>
