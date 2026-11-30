"""Serve bot-owned snapshots without starting a market feed or a trading engine."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from urllib.parse import urlsplit


ROOT = Path(__file__).resolve().parent.parent
PUBLISH_DIR = ROOT / 'bot_state'


@dataclass(frozen=True)
class Source:
    bot_id: str
    name: str
    path: Path
    format: str = 'snapshot'


DEFAULT_SOURCES = (
    Source('winner_51', 'Winner 51', ROOT.parent / 'winner of 51/run_session/practice_state.json', 'practice_state'),
    Source('bot_51_1', '51.1', ROOT.parent / '51.1/run_session/practice_state.json', 'practice_state'),
    Source('chad_25', 'Chad 25', ROOT.parent / 'chad 25/live_run_bot_25_chand_4l_f14k_l2500_t70_tr52/practice_state.json', 'practice_state'),
    Source('champion_omega', 'Champion Omega', ROOT.parent / 'champion_omega/champion_live_run/practice_state.json', 'practice_state'),
    Source('live_trading_bot', 'Live Trading Bot (Gravitas)', PUBLISH_DIR / 'live_trading_bot.json'),
    Source('shock_adaptive_lock', 'Shock Adaptive Lock', PUBLISH_DIR / 'shock_adaptive_lock.json'),
    Source('shock_adaptive_focused', 'Shock Adaptive Focused', PUBLISH_DIR / 'shock_adaptive_focused.json'),
    Source('new_mixed_bot', 'New Mixed Bot', PUBLISH_DIR / 'new_mixed_bot.json'),
)


def load_sources(manifest: Path | None = None) -> tuple[Source, ...]:
    sources = {source.bot_id: source for source in DEFAULT_SOURCES}
    if manifest is None:
        return tuple(sources.values())

    manifest = manifest.expanduser().resolve()
    entries = json.loads(manifest.read_text(encoding='utf-8'))
    if not isinstance(entries, dict):
        raise ValueError('The source manifest must map bot IDs to source objects')
    for bot_id, entry in entries.items():
        default = sources.get(bot_id)
        if not bot_id.strip() or not isinstance(entry, dict):
            raise ValueError('Each source must have a bot ID and a source object')
        name = entry.get('name', default.name if default else bot_id)
        format_name = entry.get('format', default.format if default else 'snapshot')
        path = entry.get('path', str(default.path) if default else None)
        if not isinstance(name, str) or not name.strip() or not isinstance(path, str) or not path.strip():
            raise ValueError(f'Source {bot_id} needs a name and a file path')
        if format_name not in ('snapshot', 'practice_state'):
            raise ValueError(f'Source {bot_id} has an unsupported format')
        source_path = Path(path).expanduser()
        sources[bot_id] = Source(bot_id, name, manifest.parent / source_path, format_name)
    return tuple(sources.values())


def reject_nonfinite(value: str):
    raise ValueError(f'Invalid JSON number: {value}')


def read_source(source: Source) -> dict:
    card = {'id': source.bot_id, 'name': source.name, 'source': str(source.path)}
    try:
        with source.path.open(encoding='utf-8') as handle:
            state = json.load(handle, parse_constant=reject_nonfinite)
    except FileNotFoundError:
        return {**card, 'availability': 'missing'}
    except (OSError, UnicodeError, ValueError):
        return {**card, 'availability': 'unreadable'}

    if not isinstance(state, dict):
        return {**card, 'availability': 'unreadable'}
    if source.format == 'practice_state':
        if 'position' not in state:
            return {**card, 'availability': 'unreadable'}
        position = state['position']
        if position is not None and not isinstance(position, dict):
            return {**card, 'availability': 'unreadable'}
        positions = [position] if position is not None else []
        updated_at = state.get('last_snapshot')
    else:
        positions = state.get('positions')
        updated_at = state.get('updated_at')
    trades = state.get('trades')
    for records in (positions, trades):
        if not isinstance(records, list) or any(not isinstance(record, dict) for record in records):
            return {**card, 'availability': 'unreadable'}

    return {
        **card,
        'availability': 'reported',
        'positions': positions,
        'trades': trades,
        'updated_at': updated_at,
        'day': state.get('day'),
        'status': state.get('status'),
        'cash': state.get('cash'),
        'equity': state.get('equity'),
        'pending': state.get('pending'),
        'last_decision': state.get('last_decision'),
    }


def run_observer(port: int, sources: tuple[Source, ...]):
    page = (Path(__file__).parent / 'templates' / 'observer.html').read_bytes()
    stylesheet = (Path(__file__).parent / 'static' / 'arena.css').read_bytes()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            path = urlsplit(self.path).path
            if path == '/':
                self.send_content(page, 'text/html; charset=utf-8')
            elif path == '/static/arena.css':
                self.send_content(stylesheet, 'text/css; charset=utf-8')
            elif path == '/api/state':
                state = {
                    'checked_at': datetime.now(timezone.utc).isoformat(),
                    'bots': [read_source(source) for source in sources],
                }
                self.send_content(json.dumps(state).encode('utf-8'), 'application/json')
            elif path == '/favicon.ico':
                self.send_response(204)
                self.end_headers()
            else:
                self.send_error(404)

        def do_POST(self):
            self.send_response(405)
            self.send_header('Allow', 'GET')
            self.send_header('Content-Length', '0')
            self.end_headers()

        def send_content(self, content: bytes, content_type: str):
            self.send_response(200)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(content)))
            self.send_header('Cache-Control', 'no-store')
            self.send_header('X-Content-Type-Options', 'nosniff')
            self.end_headers()
            self.wfile.write(content)

        def log_request(self, code='-', size='-'):
            if str(code).startswith(('4', '5')):
                super().log_request(code, size)

    with ThreadingHTTPServer(('127.0.0.1', port), Handler) as server:
        print(f'Live UI is watching {len(sources)} bot state files at http://127.0.0.1:{server.server_port}', flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
