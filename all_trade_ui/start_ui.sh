#!/bin/bash
# Open the bot activity display.
cd "$(dirname "$0")/.." || exit 1
exec python3 -m all_trade_ui.run "$@"
