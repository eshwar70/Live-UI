#!/bin/bash
# Open the bot activity display from Finder.
cd "$(dirname "$0")" || exit 1
exec ./all_trade_ui/start_ui.sh "$@"
