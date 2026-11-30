#!/usr/bin/env python3
"""Launch the read-only display or explicitly start the legacy paper arena."""

import argparse
import os
from pathlib import Path
import sys
import threading
import webbrowser

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from all_trade_ui.observer import load_sources, run_observer


def main():
    parser = argparse.ArgumentParser(description='Live UI — bot activity')
    parser.add_argument('--port', type=int, default=os.environ.get('ALL_TRADE_UI_PORT', '8888'))
    parser.add_argument('--no-browser', action='store_true', help='Do not automatically open the browser')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--legacy-arena', action='store_true', help='Start the old integrated paper arena')
    mode.add_argument('--review', action='store_true', help='Start a separate, paused legacy paper session')
    parser.add_argument('--sources', type=Path, help='JSON file mapping bot IDs to their state files')
    args = parser.parse_args()
    legacy = args.legacy_arena or args.review
    if legacy and args.sources:
        parser.error('--sources is only available in the read-only display')

    try:
        sources = () if legacy else load_sources(args.sources)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    if not args.no_browser:
        browser = threading.Timer(0.75, webbrowser.open, args=(f'http://127.0.0.1:{args.port}',))
        browser.daemon = True
        browser.start()
    try:
        if legacy:
            from all_trade_ui.server import run_server

            run_server(args.port, review=args.review)
        else:
            run_observer(args.port, sources)
    except OSError as exc:
        parser.exit(1, f'Live UI could not listen on port {args.port}: {exc.strerror}. Choose another port with --port.\n')


if __name__ == '__main__':
    main()
