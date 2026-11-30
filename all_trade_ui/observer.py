"""Serve bot-owned snapshots without starting a market feed or a trading engine."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timezone
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import sys
import time
from urllib.parse import urlsplit

from .processes import Runner, Runners


ROOT = Path(__file__).resolve().parent.parent
PUBLISH_DIR = ROOT / 'bot_state'


@dataclass(frozen=True)
class Source:
    bot_id: str
    name: str
    path: Path
    format: str = 'snapshot'
    command: tuple[str, ...] = ()
    cwd: Path = ROOT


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

STANDALONE_SCRIPTS = {
    'winner_51': 'winner of 51/winner_51_bot.py',
    'bot_51_1': '51.1/winner_51_1_bot.py',
    'chad_25': 'chad 25/bot.py',
    'champion_omega': 'champion_omega/champion_bot.py',
}


def default_source(source):
    script_name = STANDALONE_SCRIPTS.get(source.bot_id)
    if script_name is None:
        return source
    script = ROOT.parent / script_name
    if not script.is_file():
        return source
    command = (sys.executable, str(script), 'run')
    if source.bot_id == 'chad_25':
        command += ('--output', str(source.path.parent))
    return replace(source, command=command)


def load_sources(manifest: Path | None = None) -> tuple[Source, ...]:
    sources = {source.bot_id: default_source(source) for source in DEFAULT_SOURCES}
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
        default_command = default.command if default and 'path' not in entry else ()
        command = entry.get('command', list(default_command))
        cwd = entry.get('cwd', str(default.cwd) if default_command and 'command' not in entry else '.')
        if not isinstance(command, list) or any(not isinstance(arg, str) or not arg or '\x00' in arg for arg in command):
            raise ValueError(f'Source {bot_id} command must be an array of nonempty strings')
        if not isinstance(cwd, str) or not cwd.strip():
            raise ValueError(f'Source {bot_id} cwd must be a directory path')
        sources[bot_id] = Source(bot_id, name, manifest.parent / source_path, format_name,
                                 tuple(command), manifest.parent / Path(cwd).expanduser())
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
        'conditions': state.get('conditions'),
        'scenarios': state.get('scenarios'),
        'radar': state.get('radar'),
    }


def run_observer(port: int, sources: tuple[Source, ...], paper_port: int = 8890):
    page = (Path(__file__).parent / 'templates' / 'observer.html').read_bytes()
    stylesheet = (Path(__file__).parent / 'static' / 'arena.css').read_bytes()
    runners = Runners(sources)
    paper = Runner((sys.executable, '-m', 'all_trade_ui.run', '--review',
                    '--no-browser', '--port', str(paper_port)), ROOT)

    def start_paper():
        with runners.lock:
            if paper.status() != 'running':
                with socket.socket() as listener:
                    try:
                        listener.bind(('127.0.0.1', paper_port))
                    except OSError as exc:
                        raise ValueError(f'Paper arena port {paper_port} is already in use.') from exc
                paper.start()
            for _ in range(30):
                if paper.status() != 'running':
                    raise ValueError('Paper arena failed to start. Check the server log and install requirements.txt.')
                try:
                    socket.create_connection(('127.0.0.1', paper_port), timeout=.1).close()
                    return
                except OSError:
                    time.sleep(.1)
            raise ValueError('Paper arena is still starting. Try again shortly.')

    class Handler(BaseHTTPRequestHandler):
        def forward_paper(self, path, body=None):
            if paper.status() != 'running':
                self.send_error(502, 'Open the paper arena from the dashboard first')
                return
            connection = HTTPConnection('127.0.0.1', paper_port, timeout=30)
            try:
                headers = {'Content-Type': self.headers.get_content_type()} if body else {}
                connection.request(self.command, path, body=body, headers=headers)
                response = connection.getresponse()
            except (OSError, HTTPException):
                connection.close()
                self.send_error(502, 'Open the paper arena from the dashboard first')
                return
            try:
                self.send_response(response.status)
                for name in ('Content-Type', 'Content-Length'):
                    if response.getheader(name):
                        self.send_header(name, response.getheader(name))
                self.send_header('Cache-Control', 'no-store')
                self.end_headers()
                while chunk := response.read1(65536):
                    self.wfile.write(chunk)
                    self.wfile.flush()
            except (OSError, HTTPException):
                pass
            finally:
                connection.close()

        def do_GET(self):
            path = urlsplit(self.path).path
            if path == '/':
                self.send_content(page, 'text/html; charset=utf-8')
            elif path == '/static/arena.css':
                self.send_content(stylesheet, 'text/css; charset=utf-8')
            elif path in ('/paper/', '/paper/api/state', '/paper/api/stream'):
                self.forward_paper(path.removeprefix('/paper'))
            elif path == '/api/state':
                processes = runners.snapshot()
                state = {
                    'checked_at': datetime.now(timezone.utc).isoformat(),
                    'bots': [{**read_source(source), 'runner': processes[source.bot_id]} for source in sources],
                }
                self.send_content(json.dumps(state).encode('utf-8'), 'application/json')
            elif path == '/favicon.ico':
                self.send_response(204)
                self.end_headers()
            else:
                self.send_error(404)

        def do_POST(self):
            path = urlsplit(self.path).path
            paper_action = path.removeprefix('/paper/api/')
            is_paper_action = paper_action in {
                'set_wallet', 'toggle_bot', 'toggle_all_bots', 'reset_bot', 'reset_bots',
                'start_replay', 'stop_replay', 'kill_bot', 'kill_all', 'save_arena_archive',
            }
            if path not in ('/api/runner', '/api/paper') and not is_paper_action:
                self.send_error(404)
                return
            host = self.headers.get('Host', '')
            origin = self.headers.get('Origin')
            if (host.split(':', 1)[0] not in ('localhost', '127.0.0.1')
                    or origin not in (None, f'http://{host}')):
                self.send_error(403)
                return
            try:
                length = int(self.headers.get('Content-Length', '0'))
                if is_paper_action and length == 0 and paper_action == 'stop_replay':
                    self.forward_paper(path.removeprefix('/paper'), b'')
                    return
                if self.headers.get_content_type() != 'application/json':
                    self.send_error(415)
                    return
                if not 0 < length <= 4096:
                    raise ValueError('Invalid request length.')
                body = self.rfile.read(length)
                if is_paper_action:
                    self.forward_paper(path.removeprefix('/paper'), body)
                    return
                request = json.loads(body)
                if not isinstance(request, dict):
                    raise ValueError('Expected an object.')
                if path == '/api/paper':
                    start_paper()
                    result = {'path': '/paper/'}
                else:
                    action, bot_id = request.get('action'), request.get('bot_id')
                    if action not in ('start', 'stop', 'restart', 'kill') or (bot_id is not None and not isinstance(bot_id, str)):
                        raise ValueError('Invalid runner action.')
                    result = {'errors': runners.control(action, bot_id)}
                self.send_json(result)
            except ValueError as exc:
                self.send_json({'error': str(exc)}, 400)

        def send_json(self, value, status=200):
            self.send_content(json.dumps(value).encode('utf-8'), 'application/json', status)

        def send_content(self, content: bytes, content_type: str, status=200):
            self.send_response(status)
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
        finally:
            runners.control('stop', None)
            paper.stop()
