# group_chat_app.py
import asyncio
import websockets
import http.server
import socketserver
import threading
import json
import sqlite3
import secrets
from urllib.parse import urlparse, parse_qs
from datetime import datetime, timedelta
import time

DB_FILE = "groups.db"
WS_PORT = 8000
HTTP_PORT = 8081
CLEANUP_INTERVAL = 5  # seconds


# ----------------- Database helpers -----------------
def init_db():
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("""
    CREATE TABLE IF NOT EXISTS groups (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        coupon TEXT UNIQUE,
        expires_at INTEGER
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT,
        group_coupon TEXT,
        expires_at INTEGER
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        group_coupon TEXT,
        username TEXT,
        text TEXT,
        timestamp INTEGER
    )""")
    conn.commit()
    conn.close()


def now_ts():
    return int(time.time())


def generate_coupon(length=6):
    return secrets.token_urlsafe(length)[:length].upper()


def create_group(duration_minutes):
    coupon = generate_coupon(6)
    expires_ts = now_ts() + int(duration_minutes) * 60
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("INSERT INTO groups (coupon, expires_at) VALUES (?, ?)", (coupon, expires_ts))
    conn.commit()
    conn.close()
    return coupon, expires_ts


def group_exists_and_active(coupon):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT expires_at FROM groups WHERE coupon = ?", (coupon,))
    row = c.fetchone()
    conn.close()
    if not row:
        return False, None
    expires_at = row[0]
    return (expires_at > now_ts()), expires_at


def add_user_to_group(username, coupon, duration_minutes):
    expires_ts = now_ts() + int(duration_minutes) * 60
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("INSERT INTO users (username, group_coupon, expires_at) VALUES (?, ?, ?)", (username, coupon, expires_ts))
    conn.commit()
    conn.close()
    return expires_ts


def remove_user_from_group(username, coupon):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("DELETE FROM users WHERE username = ? AND group_coupon = ?", (username, coupon))
    conn.commit()
    conn.close()


def delete_group(coupon):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("DELETE FROM groups WHERE coupon = ?", (coupon,))
    c.execute("DELETE FROM users WHERE group_coupon = ?", (coupon,))
    c.execute("DELETE FROM messages WHERE group_coupon = ?", (coupon,))
    conn.commit()
    conn.close()


def save_message(coupon, username, text):
    ts = now_ts()
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("INSERT INTO messages (group_coupon, username, text, timestamp) VALUES (?, ?, ?, ?)",
              (coupon, username, text, ts))
    conn.commit()
    conn.close()
    return ts


def get_messages(coupon, limit=200):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT username, text, timestamp FROM messages WHERE group_coupon = ? ORDER BY id ASC LIMIT ?",
              (coupon, limit))
    rows = c.fetchall()
    conn.close()
    return [{"username": r[0], "text": r[1], "timestamp": r[2]} for r in rows]


def get_users_in_group(coupon):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT username, expires_at FROM users WHERE group_coupon = ?", (coupon,))
    rows = c.fetchall()
    conn.close()
    return [{"username": r[0], "expires_at": r[1]} for r in rows]


def expire_users_and_groups():
    """Remove expired users and groups. Return lists of removed users and removed groups."""
    removed_users = []
    removed_groups = []
    ts = now_ts()
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    # expired users
    c.execute("SELECT username, group_coupon FROM users WHERE expires_at <= ?", (ts,))
    rows = c.fetchall()
    for username, coupon in rows:
        removed_users.append({"username": username, "group_coupon": coupon})
    c.execute("DELETE FROM users WHERE expires_at <= ?", (ts,))
    # expired groups
    c.execute("SELECT coupon FROM groups WHERE expires_at <= ?", (ts,))
    rows = c.fetchall()
    for (coupon,) in rows:
        removed_groups.append(coupon)
    for coupon in removed_groups:
        # delete all group data
        c.execute("DELETE FROM groups WHERE coupon = ?", (coupon,))
        c.execute("DELETE FROM users WHERE group_coupon = ?", (coupon,))
        c.execute("DELETE FROM messages WHERE group_coupon = ?", (coupon,))
    conn.commit()
    conn.close()
    return removed_users, removed_groups


# --------------- WebSocket state ---------------
# Map coupon -> set of websockets
WS_GROUPS = {}
# Map websocket -> (coupon, username)
WS_META = {}


async def notify_user_removed(ws, username):
    try:
        await ws.send(json.dumps({"type": "kicked", "reason": "your personal expiry ended"}))
    except:
        pass


async def notify_group_deleted(ws, coupon):
    try:
        await ws.send(json.dumps({"type": "group_deleted", "coupon": coupon, "reason": "group expired"}))
    except:
        pass


async def broadcast_to_group(coupon, message_json, exclude_ws=None):
    conns = WS_GROUPS.get(coupon, set()).copy()
    dead = []
    for w in conns:
        if w == exclude_ws:
            continue
        try:
            await w.send(message_json)
        except:
            dead.append(w)
    for w in dead:
        # cleanup
        conns.discard(w)
        if w in WS_META:
            WS_META.pop(w)
    WS_GROUPS[coupon] = conns


# WebSocket handler for real-time chat
async def ws_handler(websocket, path):
    # path expected: /ws?coupon=ABC&username=Bob
    parsed = urlparse(path)
    params = parse_qs(parsed.query)
    coupon = params.get("coupon", [None])[0]
    username = params.get("username", [None])[0]

    if not coupon or not username:
        await websocket.send(json.dumps({"type": "error", "message": "missing coupon or username in ws query"}))
        await websocket.close()
        return

    # verify group exists and user is present in DB and still active
    active, g_expires = group_exists_and_active(coupon)
    if not active:
        await websocket.send(json.dumps({"type": "error", "message": "group does not exist or is expired"}))
        await websocket.close()
        return

    # verify that the user exists in users table and not expired
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT expires_at FROM users WHERE username = ? AND group_coupon = ?", (username, coupon))
    row = c.fetchone()
    conn.close()
    if not row:
        await websocket.send(json.dumps({"type": "error", "message": "you must join group via join API before opening websocket"}))
        await websocket.close()
        return
    user_expires = row[0]
    if user_expires <= now_ts():
        await websocket.send(json.dumps({"type": "error", "message": "your personal expiry already ended"}))
        await websocket.close()
        return

    # register websocket
    WS_META[websocket] = (coupon, username)
    WS_GROUPS.setdefault(coupon, set()).add(websocket)

    # send existing messages
    past = get_messages(coupon)
    await websocket.send(json.dumps({"type": "history", "messages": past, "group_expires_at": g_expires}))

    # inform others about new user list
    await send_user_list_update(coupon)

    try:
        async for msg_text in websocket:
            # Expect JSON: {"type":"message","text":"hello"}
            try:
                data = json.loads(msg_text)
            except:
                continue
            if data.get("type") == "message":
                text = data.get("text", "")
                # Save message
                ts = save_message(coupon, username, text)
                payload = {"type": "message", "data": {"username": username, "text": text, "timestamp": ts}}
                await broadcast_to_group(coupon, json.dumps(payload), exclude_ws=None)
    except websockets.ConnectionClosed:
        pass
    finally:
        # cleanup on disconnect
        if websocket in WS_META:
            WS_GROUPS.get(coupon, set()).discard(websocket)
            WS_META.pop(websocket, None)
            await send_user_list_update(coupon)


async def send_user_list_update(coupon):
    users = get_users_in_group(coupon)
    payload = {"type": "users", "data": users}
    await broadcast_to_group(coupon, json.dumps(payload))


# --------------- HTTP API + static file server ---------------
class APIHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        return  # silence logs

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path == "/api/create_group":
            self.handle_create_group()
        elif parsed.path == "/api/join_group":
            self.handle_join_group()
        else:
            self.send_response(404)
            self.end_headers()

    def read_json_body(self):
        length = int(self.headers.get('Content-Length', 0))
        if length == 0:
            return {}
        raw = self.rfile.read(length).decode("utf-8")
        return json.loads(raw)

    def handle_create_group(self):
        body = self.read_json_body()
        duration = int(body.get("duration_minutes", 10))
        coupon, expires_at = create_group(duration)
        resp = {"coupon": coupon, "expires_at": expires_at}
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(resp).encode("utf-8"))

    def handle_join_group(self):
        body = self.read_json_body()
        coupon = body.get("coupon")
        username = body.get("username")
        duration = int(body.get("duration_minutes", 10))
        ok, group_expires = group_exists_and_active(coupon)
        if not ok:
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"error": "invalid or expired coupon"}).encode("utf-8"))
            return
        # Check personal expiry doesn't exceed group expiry - it's allowed to be longer, but user will be kicked when group ends
        expires_ts = add_user_to_group(username, coupon, duration)
        messages = get_messages(coupon)
        users = get_users_in_group(coupon)
        resp = {"ok": True, "user_expires_at": expires_ts, "group_expires_at": group_expires, "messages": messages, "users": users}
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(resp).encode("utf-8"))


def run_http_server():
    Handler = APIHandler
    with socketserver.TCPServer(("localhost", HTTP_PORT), Handler) as httpd:
        print(f"✅ HTTP server (files + API) running on http://localhost:{HTTP_PORT}")
        httpd.serve_forever()


# --------------- Background cleanup ---------------
async def cleanup_loop():
    while True:
        removed_users, removed_groups = expire_users_and_groups()
        # notify websockets about removed users and deleted groups
        # For removed users -> send "kicked" to their ws connections (if any)
        to_notify_deleted_groups = set(removed_groups)
        # Notify user-level: we need to find websockets whose meta match removed users
        for ws, meta in list(WS_META.items()):
            coupon, username = meta
            for ru in removed_users:
                if ru["group_coupon"] == coupon and ru["username"] == username:
                    try:
                        await ws.send(json.dumps({ "type": "expired", "message": "Your chat duration is over."
                    }))
                    except:
                        pass
                    try:
                        await ws.close()
                    except:
                        pass
                    WS_META.pop(ws, None)
                    WS_GROUPS.get(coupon, set()).discard(ws)
                    break
        # For deleted groups, notify and close all connections in that group
        for coupon in to_notify_deleted_groups:
            conns = WS_GROUPS.get(coupon, set()).copy()
            for ws in conns:
                try:
                    await ws.send(json.dumps({"type": "group_deleted", "reason": "group expired"}))
                except:
                    pass
                try:
                    await ws.close()
                except:
                    pass
                WS_META.pop(ws, None)
            WS_GROUPS.pop(coupon, None)
        await asyncio.sleep(CLEANUP_INTERVAL)


# --------------- startup ---------------
def start_services():
    init_db()
    # Run HTTP server in thread
    threading.Thread(target=run_http_server, daemon=True).start()

    # Run websocket server + cleanup loop in asyncio
    async def main_async():
        ws_server = await websockets.serve(ws_handler, "localhost", WS_PORT)
        print(f"✅ WebSocket server running on ws://localhost:{WS_PORT}/ws?coupon=XXX&username=YYY")
        # Spawn cleanup task
        asyncio.create_task(cleanup_loop())
        await ws_server.wait_closed()

    asyncio.run(main_async())


if __name__ == "__main__":
    start_services()
