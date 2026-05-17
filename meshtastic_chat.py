#!/usr/bin/env python3
import asyncio
import sqlite3
import threading
from argparse import ArgumentParser, BooleanOptionalAction
from collections import deque
from datetime import datetime
from pathlib import Path

from prompt_toolkit import Application
from prompt_toolkit.buffer import Buffer
from prompt_toolkit.data_structures import Point
from prompt_toolkit.document import Document
from prompt_toolkit.key_binding import KeyBindings
from prompt_toolkit.layout import Layout
from prompt_toolkit.layout.containers import HSplit, Window
from prompt_toolkit.layout.controls import BufferControl, FormattedTextControl, UIContent
from prompt_toolkit.styles import Style

from pubsub import pub
from meshtastic.serial_interface import SerialInterface
from meshtastic.protobuf import mesh_pb2

MAX_TEXT_LEN: int = mesh_pb2.Constants.DATA_PAYLOAD_LEN

# ── Config ────────────────────────────────────────────────────────────────────

_CONFIG_DIR  = Path.home() / ".meshtastic_chat"
_CONFIG_FILE = _CONFIG_DIR / "config"

_CONFIG_TEMPLATE = """\
# Meshtastic chat configuration

# Serial device
device = /dev/ttyUSB0

# Default channel index
default_channel = 0

# VT100 mode: no colours, compatible with old hardware terminals (true/false)
vt100 = false
"""

def _load_config() -> dict:
    """Read the config file, creating it with defaults if absent; return key/value dict."""
    _CONFIG_DIR.mkdir(exist_ok=True)
    if not _CONFIG_FILE.exists():
        _CONFIG_FILE.write_text(_CONFIG_TEMPLATE)
    cfg = {}
    for line in _CONFIG_FILE.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" in line:
            key, _, value = line.partition("=")
            cfg[key.strip()] = value.strip()
    return cfg


# ── Database ──────────────────────────────────────────────────────────────────

_db_conn: sqlite3.Connection = None
_db_lock = threading.Lock()


def _db_init(device_hex_id: str) -> None:
    """Open (or create) the per-device SQLite database and ensure tables exist."""
    global _db_conn
    db_path = _CONFIG_DIR / f"log_{device_hex_id}.db"
    _db_conn = sqlite3.connect(str(db_path), check_same_thread=False)
    with _db_lock:
        _db_conn.executescript("""
            CREATE TABLE IF NOT EXISTS channels (
                idx       INTEGER PRIMARY KEY,
                name      TEXT,
                encrypted INTEGER
            );
            CREATE TABLE IF NOT EXISTS messages (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp   INTEGER NOT NULL,
                channel_idx INTEGER NOT NULL,
                direction   TEXT    NOT NULL,
                from_id     TEXT,
                from_name   TEXT,
                text        TEXT    NOT NULL,
                mesh_id     INTEGER,
                ack         TEXT    DEFAULT 'none'
            );
        """)
        _db_conn.commit()


def _db_update_channels() -> None:
    """Upsert channel metadata from the connected device into the database."""
    if _db_conn is None or _iface is None:
        return
    with _db_lock:
        for ch in _iface.localNode.channels:
            if ch.role == 0:
                continue
            name = ch.settings.name or "default"
            enc  = _psk_label(ch.settings.psk)
            _db_conn.execute(
                "INSERT OR REPLACE INTO channels (idx, name, encrypted) VALUES (?, ?, ?)",
                (ch.index, name, enc),
            )
        _db_conn.commit()


def _db_log_recv(channel_idx: int, from_id: str, from_name: str, text: str) -> None:
    """Persist a received message to the database."""
    if _db_conn is None:
        return
    ts = int(datetime.now().timestamp())
    with _db_lock:
        _db_conn.execute(
            "INSERT INTO messages (timestamp, channel_idx, direction, from_id, from_name, text)"
            " VALUES (?, ?, 'recv', ?, ?, ?)",
            (ts, channel_idx, from_id, from_name, text),
        )
        _db_conn.commit()


def _db_log_sent(channel_idx: int, text: str, mesh_id: int) -> None:
    """Persist a sent message to the database with ack status 'pending'."""
    if _db_conn is None:
        return
    ts = int(datetime.now().timestamp())
    with _db_lock:
        _db_conn.execute(
            "INSERT INTO messages (timestamp, channel_idx, direction, text, mesh_id, ack)"
            " VALUES (?, ?, 'sent', ?, ?, 'pending')",
            (ts, channel_idx, text, mesh_id),
        )
        _db_conn.commit()


def _db_update_ack(mesh_id: int, status: str) -> None:
    """Update the ack status of a previously sent message by mesh_id."""
    if _db_conn is None:
        return
    with _db_lock:
        _db_conn.execute(
            "UPDATE messages SET ack = ? WHERE mesh_id = ?",
            (status, mesh_id),
        )
        _db_conn.commit()


def _db_read_history(channel_idx: int, limit: int = 100) -> list:
    """Return the last `limit` messages for channel_idx from the database, oldest first."""
    if _db_conn is None:
        return []
    with _db_lock:
        cur = _db_conn.execute(
            "SELECT timestamp, channel_idx, direction, from_name, text, ack, mesh_id"
            " FROM messages WHERE channel_idx = ? ORDER BY id DESC LIMIT ?",
            (channel_idx, limit),
        )
        return list(reversed(cur.fetchall()))


# ── Runtime state ─────────────────────────────────────────────────────────────

MAX_MESSAGES = 1000

_messages: deque = deque(maxlen=MAX_MESSAGES)
_app: Application = None
_channel: int = 0
_node_list: list = []
_iface: SerialInterface = None
_status: str = "Not connected"
_serial_dev: str = "/dev/ttyUSB0"
_scroll_offset: int = 0   # lines scrolled up from the bottom; 0 = newest visible
_output_line_count: int = 0
_window_height: int = 0
_unread: dict = {}         # channel_idx -> count of messages received while not active


def _add_message(style: str, text: str) -> None:
    """Append a timestamped message to the display queue and trigger a redraw."""
    ts = datetime.now().strftime("%H:%M:%S")
    _messages.append((style, f"[{ts}] {text}"))
    if _app is not None and _app.is_running:
        _app.invalidate()


def _add_history_message(style: str, text: str) -> None:
    """Add a message without a live timestamp (used when replaying DB history)."""
    _messages.append((style, text))


def _get_output_text():
    """Return the full message list as a prompt_toolkit formatted-text sequence."""
    result = []
    for style, text in list(_messages):
        result.append((style, text))
        result.append(("", "\n"))
    return result


def _psk_label(psk: bytes) -> str:
    """Classify a channel PSK as 'open' (empty), 'dflt' (default key \\x01), or 'enc' (custom)."""
    if not psk:
        return "open"
    if psk == b"\x01":
        return "dflt"
    return "enc"


def _get_status_text():
    """Return the status bar content as a prompt_toolkit formatted-text sequence."""
    ch_info = f"Ch:{_channel}"
    if _iface is not None:
        try:
            ch = _iface.localNode.channels[_channel]
            name = ch.settings.name or "default"
            enc = _psk_label(ch.settings.psk)
            ch_info = f"Ch:{_channel} {name} [{enc}]"
        except (IndexError, AttributeError):
            pass
    scroll = f"  [^{_scroll_offset}]" if _scroll_offset else ""
    unread = "  " + " ".join(
        f"{ch}:{n}" for ch, n in sorted(_unread.items()) if n > 0
    ) if any(_unread.values()) else ""
    return [
        ("class:status", f" {ch_info}  {_serial_dev}  {_status}{scroll}{unread} "),
    ]


class _BottomAnchoredControl(FormattedTextControl):
    """Provides cursor position and line count for get_vertical_scroll.

    wrap_lines=False is required: get_vertical_scroll is only honoured by
    _scroll_without_linewrapping, and cursor + scroll must be consistent so
    that the subsequent do_scroll() call leaves the value untouched.
    Invariant: scroll = line_count - 1 - height - offset
               cursor.y = line_count - 2 - offset  (last real message line)
    """

    def create_content(self, width: int, height: int) -> UIContent:
        """Build UIContent with cursor anchored to the bottom minus the current scroll offset."""
        global _output_line_count, _window_height
        content = super().create_content(width, height)
        _output_line_count = content.line_count
        if height:
            _window_height = height
        # line_count - 1 skips the trailing empty line produced by the final \n
        last = max(0, content.line_count - 2)
        cursor_y = max(0, last - _scroll_offset)
        return UIContent(
            get_line=content.get_line,
            line_count=content.line_count,
            cursor_position=Point(x=0, y=cursor_y),
            menu_position=None,
            show_cursor=False,
        )


def _output_vertical_scroll(window) -> int:
    """Return the scroll position consistent with the cursor set in create_content."""
    return max(0, _output_line_count - 1 - _window_height - _scroll_offset)


# ── Meshtastic callbacks ──────────────────────────────────────────────────────

def _on_receive(packet, interface) -> None:
    """pypubsub callback for all incoming packets; logs every channel, displays the active one only."""
    try:
        if packet["decoded"]["portnum"] == "TEXT_MESSAGE_APP":
            msg = packet["decoded"]["payload"].decode("utf-8")
            fromnum = packet["fromId"]
            pkt_ch = packet["channel"]
            shortname = next(
                (n["user"]["shortName"] for n in _node_list if n["num"] == fromnum),
                str(fromnum),
            )
            _db_log_recv(pkt_ch, str(fromnum), shortname, msg)
            if pkt_ch == _channel:
                _add_message("class:msg-received", f"RCV {shortname}: {msg}")
            else:
                _unread[pkt_ch] = _unread.get(pkt_ch, 0) + 1
                if _app is not None and _app.is_running:
                    _app.invalidate()
    except (KeyError, UnicodeDecodeError):
        pass
    _handle_ack(packet)


def _handle_ack(packet) -> None:
    """Extract a routing ACK or ERR from a packet and display and persist the result."""
    decoded = packet.get("decoded", {})
    if "routing" in decoded:
        req_id = decoded.get("requestId", "?")
        reason = decoded["routing"].get("errorReason", "NONE")
        if reason != "NONE":
            _add_message("class:msg-error", f"ERR[{req_id}]: {reason}")
            _db_update_ack(req_id, f"err:{reason}")
        else:
            _add_message("class:msg-ack", f"ACK[{req_id}]")
            _db_update_ack(req_id, "ack")


def _send_message(text: str) -> None:
    """Send a text message on the active channel, rejecting it if it exceeds MAX_TEXT_LEN."""
    if not text.strip() or _iface is None:
        return
    if len(text.strip().encode("utf-8")) > MAX_TEXT_LEN:
        _add_message("class:msg-error", f"ERR: message too long ('{text.strip()[:10]}')")
        return
    try:
        result = _iface.sendText(text.strip(), wantAck=True, channelIndex=_channel)
        _add_message("class:msg-sent", f"SND[{result.id}]: {text.strip()}")
        _db_log_sent(_channel, text.strip(), result.id)
    except Exception as exc:
        _add_message("class:msg-error", f"Send error: {exc}")


# ── Layout ────────────────────────────────────────────────────────────────────

_input_buffer = Buffer(name="input")

_output_window = Window(
    content=_BottomAnchoredControl(_get_output_text, focusable=False),
    wrap_lines=False,
    get_vertical_scroll=_output_vertical_scroll,
)
_status_window = Window(
    content=FormattedTextControl(_get_status_text),
    height=1,
    style="class:status",
)
_input_window = Window(
    content=BufferControl(buffer=_input_buffer, focusable=True),
    height=1,
    get_line_prefix=lambda lineno, wrap: [("class:prompt", "> ")],
)

_layout = Layout(
    HSplit([_output_window, _status_window, _input_window]),
    focused_element=_input_window,
)

_style_color = Style.from_dict(
    {
        "msg-received": "#ffffff bg:#005f5f",
        "msg-sent":     "#ffffff bg:#5f5f00",
        "msg-ack":      "#ffffff bg:#005f00",
        "msg-error":    "#ffffff bg:#af0000",
        "msg-history":  "#888888",
        "status":       "reverse",
        "prompt":       "bold",
    }
)

# VT100 mode: no colors, only reverse video for the status bar and bold prompt.
_style_vt100 = Style.from_dict(
    {
        "status": "reverse",
        "prompt": "bold",
    }
)

_kb = KeyBindings()


# ── Commands ──────────────────────────────────────────────────────────────────

_COMMANDS = {
    "/channel N": "switch to channel N",
    "/channels":  "list channels on the device",
    "/exit":      "quit the application",
    "/help":      "list available commands",
    "/nodes active": "list nodes heard in the last hour (default)",
    "/nodes seen":   "list nodes heard at least once",
    "/nodes all":    "list all known nodes",
    "/resend":       "resend the last message on this channel",
    "/cleardb":      "delete all messages from the local database",
}
# Unique command names (first word of each key), used for tab completion.
_CMD_NAMES = sorted({k.split()[0] for k in _COMMANDS})


def _cmd_channels() -> None:
    """List all enabled channels with index, name, encryption label, and active marker."""
    if _iface is None:
        _add_message("class:msg-error", "Not connected.")
        return
    channels = _iface.localNode.channels
    if not channels:
        _add_message("", "No channels found.")
        return
    _add_message("", "Channels:")
    for ch in channels:
        if ch.role == 0:  # DISABLED
            continue
        name = ch.settings.name or "(default)"
        encrypted = _psk_label(ch.settings.psk)
        active = " *" if ch.index == _channel else ""
        _add_message("", f"  [{ch.index}] {name}  {encrypted}{active}")


def _cmd_channel(arg: str) -> None:
    """Switch to a channel: clear the display, replay its history, and reset its unread count."""
    global _channel, _scroll_offset
    if not arg:
        _add_message("class:msg-error", "Usage: /channel N")
        return
    try:
        idx = int(arg)
    except ValueError:
        _add_message("class:msg-error", f"Not a number: {arg!r}")
        return
    if _iface is None:
        _add_message("class:msg-error", "Not connected.")
        return
    channels = _iface.localNode.channels
    if idx < 0 or idx >= len(channels) or channels[idx].role == 0:
        _add_message("class:msg-error", f"Channel {idx} does not exist or is disabled.")
        return
    _channel = idx
    _scroll_offset = 0
    _unread[idx] = 0
    _messages.clear()
    name = channels[idx].settings.name or "(default)"
    _replay_history(idx)
    _add_message("class:msg-ack", f"Switched to channel {idx} ({name}).")


def _cmd_nodes(arg: str) -> None:
    """List mesh nodes filtered by active (last hour), seen (any lastHeard), or all."""
    if _iface is None:
        _add_message("class:msg-error", "Not connected.")
        return
    if arg and arg not in ("all", "seen", "active"):
        _add_message("class:msg-error", "Usage: /nodes [active|seen|all]")
        return
    nodes = _iface.nodes
    if not nodes:
        _add_message("", "No nodes found.")
        return
    local_num = _iface.localNode.nodeNum
    now = datetime.now().timestamp()
    _add_message("", f"{'ID':<12} {'Short':<6} {'Long':<24} {'HW Model':<20} Last heard")
    for n in nodes.values():
        ts = n.get("lastHeard")
        is_local = n.get("num") == local_num
        if arg == "active" or not arg:
            if not is_local and (not ts or now - ts > 3600):
                continue
        elif arg == "seen":
            if not is_local and not ts:
                continue
        node_id   = n.get("user", {}).get("id", "?")
        short     = n.get("user", {}).get("shortName", "?")
        long_name = n.get("user", {}).get("longName", "?")
        hw        = n.get("user", {}).get("hwModel", "?")
        last      = datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S") if ts else "never"
        marker    = " (local)" if is_local else ""
        _add_message("", f"{node_id:<12} {short:<6} {long_name:<24} {hw:<20} {last}{marker}")


def _cmd_cleardb() -> None:
    """Delete all messages from the database, leaving the current session display intact."""
    if _db_conn is None:
        _add_message("class:msg-error", "No database open.")
        return
    with _db_lock:
        _db_conn.execute("DELETE FROM messages")
        _db_conn.commit()
    _add_message("class:msg-ack", "Database cleared.")


def _cmd_resend() -> None:
    """Resend the most recent outgoing message on the current channel."""
    if _db_conn is None:
        _add_message("class:msg-error", "No history available.")
        return
    with _db_lock:
        cur = _db_conn.execute(
            "SELECT text FROM messages WHERE direction = 'sent' AND channel_idx = ?"
            " ORDER BY id DESC LIMIT 1",
            (_channel,),
        )
        row = cur.fetchone()
    if not row:
        _add_message("class:msg-error", "No previous message on this channel.")
        return
    threading.Thread(target=_send_message, args=(row[0],), daemon=True).start()


def _handle_command(text: str, app: Application) -> None:
    """Parse and dispatch a slash command entered on the input line."""
    parts = text.strip().split(None, 1)
    cmd = parts[0].lower()
    arg = parts[1] if len(parts) > 1 else ""
    if cmd == "/exit":
        app.exit()
    elif cmd == "/help":
        _add_message("", "Available commands:")
        for name, desc in _COMMANDS.items():
            _add_message("", f"  {name:20}  {desc}")
        _add_message("", "Key bindings:")
        for key, desc in (
            ("Ctrl+P", "scroll message area up"),
            ("Ctrl+N", "scroll message area down"),
            ("Ctrl+Q / Ctrl+C", "quit"),
        ):
            _add_message("", f"  {key:20}  {desc}")
    elif cmd == "/channels":
        _cmd_channels()
    elif cmd == "/channel":
        _cmd_channel(arg)
    elif cmd == "/nodes":
        _cmd_nodes(arg)
    elif cmd == "/resend":
        _cmd_resend()
    elif cmd == "/cleardb":
        _cmd_cleardb()
    else:
        _add_message("class:msg-error", f"Unknown command: {parts[0]!r}  (try /help)")


@_kb.add("enter")
def _on_enter(event) -> None:
    """Send a message or run a slash command when Enter is pressed."""
    text = _input_buffer.text
    _input_buffer.reset()
    if text.startswith("/"):
        _handle_command(text, event.app)
    elif text.strip():
        threading.Thread(target=_send_message, args=(text,), daemon=True).start()


@_kb.add("c-c")
@_kb.add("c-q")
def _on_quit(event) -> None:
    """Exit the application on Ctrl+C or Ctrl+Q."""
    event.app.exit()


@_kb.add("c-p")
def _scroll_up(event) -> None:
    """Scroll the message area up by one line (Ctrl+P)."""
    global _scroll_offset
    _scroll_offset += 1
    event.app.invalidate()


@_kb.add("c-n")
def _scroll_down(event) -> None:
    """Scroll the message area down by one line (Ctrl+N)."""
    global _scroll_offset
    _scroll_offset = max(0, _scroll_offset - 1)
    event.app.invalidate()


@_kb.add("tab")
def _on_tab(event) -> None:
    """Complete a partial slash command or the sub-argument of /nodes."""
    text = _input_buffer.text
    if not text.startswith("/"):
        return
    parts    = text.split(" ", 1)
    cmd_part = parts[0]
    has_arg  = len(parts) > 1

    if not has_arg:
        matches = [c for c in _CMD_NAMES if c.startswith(cmd_part)]
        if not matches:
            return
        if len(matches) == 1:
            new_text = matches[0] + " "
        else:
            prefix = matches[0]
            for m in matches[1:]:
                while not m.startswith(prefix):
                    prefix = prefix[:-1]
            if prefix != cmd_part:
                new_text = prefix
            else:
                _add_message("", "  " + "   ".join(matches))
                return
        _input_buffer.set_document(Document(new_text, len(new_text)))
    elif cmd_part == "/nodes":
        arg  = parts[1]
        subs = [s for s in ("active", "all", "seen") if s.startswith(arg)]
        if len(subs) == 1:
            new_text = f"/nodes {subs[0]} "
            _input_buffer.set_document(Document(new_text, len(new_text)))


# ── Initialization ────────────────────────────────────────────────────────────

def _replay_history(channel_idx: int) -> None:
    """Load and display the last 100 messages for channel_idx, then emit the session separator."""
    rows = _db_read_history(channel_idx, 100)
    if not rows:
        return
    for ts, ch_idx, direction, from_name, text, ack, mesh_id in rows:
        time_str = datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M")
        if direction == "recv":
            _add_history_message(
                "class:msg-received",
                f"[{time_str}] RCV {from_name}: {text}",
            )
        else:
            _add_history_message(
                "class:msg-sent",
                f"[{time_str}] SND[{mesh_id}]: {text}",
            )
            if ack == "ack":
                _add_history_message("class:msg-ack", f"[{time_str}] ACK[{mesh_id}]")
            elif ack and ack.startswith("err:"):
                reason = ack[4:]
                _add_history_message("class:msg-error", f"[{time_str}] ERR[{mesh_id}]: {reason}")
    _add_history_message("class:msg-history", "─" * 40)


async def _connect(args) -> None:
    """Open the serial interface, initialise the database, replay history, and subscribe to packets."""
    global _iface, _node_list, _status, _serial_dev, _channel
    _serial_dev = args.serial_dev
    _channel = args.channel
    _add_message("", f"Connecting to {args.serial_dev} ...")
    loop = asyncio.get_event_loop()
    try:
        _iface = await loop.run_in_executor(
            None, lambda: SerialInterface(args.serial_dev)
        )
        nodes = _iface.nodes or {}
        _node_list = [
            {
                "num": nid,
                "user": {"shortName": n.get("user", {}).get("shortName", "?")},
            }
            for nid, n in nodes.items()
        ]
        _status = f"Connected | {len(_node_list)} nodes"

        device_hex = f"{_iface.localNode.nodeNum:08x}"
        _db_init(device_hex)
        _db_update_channels()
        _replay_history(_channel)

        pub.subscribe(_on_receive, "meshtastic.receive")
        _add_message(
            "class:msg-ack",
            f"Ready. {len(_node_list)} nodes known. Channel {_channel}.",
        )
    except Exception as exc:
        _status = f"Error: {exc}"
        _add_message("class:msg-error", f"Connection failed: {exc}")
    if _app is not None:
        _app.invalidate()


async def _main_async() -> None:
    """Parse arguments, build the TUI application, and run it until the user quits."""
    global _app
    cfg = _load_config()

    parser = ArgumentParser(
        description="Meshtastic single-terminal chat",
        prog="meshtastic_chat.py",
    )
    parser.add_argument(
        "--channel", type=int, help="Channel index"
    )
    parser.add_argument(
        "--serial-dev", type=str, dest="serial_dev", help="Serial device"
    )
    parser.add_argument(
        "--vt100", action=BooleanOptionalAction,
        help="VT100 mode: no colours, compatible with old hardware terminals",
    )
    parser.set_defaults(
        channel=int(cfg.get("default_channel", 0)),
        serial_dev=cfg.get("device", "/dev/ttyUSB0"),
        vt100=cfg.get("vt100", "false").lower() == "true",
    )
    args = parser.parse_args()

    _app = Application(
        layout=_layout,
        style=_style_vt100 if args.vt100 else _style_color,
        key_bindings=_kb,
        full_screen=True,
    )

    asyncio.ensure_future(_connect(args))
    try:
        await _app.run_async()
    finally:
        if _iface is not None:
            _iface.close()
        if _db_conn is not None:
            _db_conn.close()


def main() -> None:
    """Entry point."""
    asyncio.run(_main_async())


if __name__ == "__main__":
    main()
