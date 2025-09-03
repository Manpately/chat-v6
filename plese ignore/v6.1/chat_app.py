# chat_app_v6.py
"""
V6 backend (LAN ready):
- REST: /api/register, /api/login, /api/forgot_password, /api/my_profile,
        /api/users, /api/create_group, /api/join_group, /api/history
- WebSocket:
    /ws/global?token=...
    /ws/dm?token=...&peer_id=<user_id>
    /ws/group?token=...&coupon=...
- SQLite DB: users, messages, groups, group_members
- Simple token sessions (in-memory map token -> user_id)
- Background cleanup for expired users/groups
"""

import asyncio
import websockets
import http.server
import socketserver
import threading
import sqlite3
import json
import secrets
import time
import hashlib
import hmac
from urllib.parse import urlparse, parse_qs

# ----------------- Config -----------------
DB_FILE = "v6_chat.db"
WS_PORT = 8000
HTTP_PORT = 8081
CLEANUP_INTERVAL = 5  # seconds
PWD_HASH_ITER = 120_000

# In-memory session tokens: token -> user_id
SESSIONS = {}

# WebSocket state:
GLOBAL_SOCKS = set()             # Global chat
DM_SOCKS = {}                    # DM: chat_id -> set of sockets
GROUP_SOCKS = {}                 # Group: coupon -> set of sockets
WS_META = {}                     # websocket -> metadata


# ----------------- Helpers -----------------
def now_ts():
    return int(time.time())

def hash_password(password, salt=None):
    if salt is None:
        salt = secrets.token_bytes(16)
    elif isinstance(salt, str):
        salt = bytes.fromhex(salt)
    dk = hashlib.pbkdf2_hmac('sha256', password.encode(), salt, PWD_HASH_ITER)
    return salt.hex() + ':' + dk.hex()

def verify_password(stored_hash, password):
    try:
        salt_hex, dk_hex = stored_hash.split(':')
        salt = bytes.fromhex(salt_hex)
        expected = bytes.fromhex(dk_hex)
        test = hashlib.pbkdf2_hmac('sha256', password.encode(), salt, PWD_HASH_ITER)
        return hmac.compare_digest(expected, test)
    except Exception:
        return False


# ----------------- DB Setup -----------------
def init_db():
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    # users
    c.execute("""
    CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT UNIQUE,
        email TEXT UNIQUE,
        password_hash TEXT,
        created_at INTEGER
    )""")
    # messages
    c.execute("""
    CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        chat_type TEXT,
        chat_id TEXT,
        sender_id INTEGER,
        sender_username TEXT,
        text TEXT,
        timestamp INTEGER
    )""")
    # groups
    c.execute("""
    CREATE TABLE IF NOT EXISTS groups (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        coupon TEXT UNIQUE,
        expires_at INTEGER
    )""")
    # group_members
    c.execute("""
    CREATE TABLE IF NOT EXISTS group_members (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        group_coupon TEXT,
        user_id INTEGER,
        username TEXT,
        expires_at INTEGER
    )""")
    conn.commit()
    conn.close()


# ----------------- DB Functions -----------------
def create_user(username, email, password):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    ph = hash_password(password)
    try:
        c.execute("INSERT INTO users (username, email, password_hash, created_at) VALUES (?, ?, ?, ?)",
                  (username, email, ph, now_ts()))
        conn.commit()
        uid = c.lastrowid
    except sqlite3.IntegrityError:
        uid = None
    conn.close()
    return uid

def get_user_by_username(username):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT id, username, email, password_hash FROM users WHERE username=?", (username,))
    row = c.fetchone()
    conn.close()
    return row

def get_user_by_id(uid):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT id, username, email FROM users WHERE id=?", (uid,))
    row = c.fetchone()
    conn.close()
    return row

def create_session(user_id):
    token = secrets.token_urlsafe(32)
    SESSIONS[token] = {"user_id": user_id, "created": now_ts()}
    return token

def auth_token(token):
    meta = SESSIONS.get(token)
    if not meta:
        return None
    return meta["user_id"]

def save_message(chat_type, chat_id, sender_id, sender_username, text):
    ts = now_ts()
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("INSERT INTO messages (chat_type, chat_id, sender_id, sender_username, text, timestamp) VALUES (?, ?, ?, ?, ?, ?)",
              (chat_type, chat_id, sender_id, sender_username, text, ts))
    conn.commit()
    conn.close()
    return ts

def get_history(chat_type, chat_id, limit=200):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT sender_username, text, timestamp FROM messages WHERE chat_type=? AND chat_id=? ORDER BY id ASC LIMIT ?",
              (chat_type, chat_id, limit))
    rows = c.fetchall()
    conn.close()
    return [{"username": r[0], "text": r[1], "timestamp": r[2]} for r in rows]

def generate_coupon(length=6):
    return secrets.token_urlsafe(length)[:length].upper()

def create_group(duration_minutes):
    coupon = generate_coupon(6)
    expires_ts = now_ts() + duration_minutes * 60
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("INSERT INTO groups (coupon, expires_at) VALUES (?, ?)", (coupon, expires_ts))
    conn.commit()
    conn.close()
    return coupon, expires_ts

def group_exists_and_active(coupon):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT expires_at FROM groups WHERE coupon=?", (coupon,))
    row = c.fetchone()
    conn.close()
    if not row: return False, None
    return row[0] > now_ts(), row[0]

def add_member_to_group(user_id, username, coupon, duration_minutes):
    expires_ts = now_ts() + duration_minutes * 60
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("INSERT INTO group_members (group_coupon, user_id, username, expires_at) VALUES (?, ?, ?, ?)",
              (coupon, user_id, username, expires_ts))
    conn.commit()
    conn.close()
    return expires_ts

def get_group_members(coupon):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT user_id, username, expires_at FROM group_members WHERE group_coupon=?", (coupon,))
    rows = c.fetchall()
    conn.close()
    return [{"user_id": r[0], "username": r[1], "expires_at": r[2]} for r in rows]

def remove_expired():
    now = now_ts()
    removed_users, removed_groups = [], []
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT user_id, username, group_coupon FROM group_members WHERE expires_at <= ?", (now,))
    for r in c.fetchall():
        removed_users.append({"user_id": r[0], "username": r[1], "group_coupon": r[2]})
    c.execute("DELETE FROM group_members WHERE expires_at <= ?", (now,))
    c.execute("SELECT coupon FROM groups WHERE expires_at <= ?", (now,))
    for r in c.fetchall():
        removed_groups.append(r[0])
    for g in removed_groups:
        c.execute("DELETE FROM groups WHERE coupon=?", (g,))
        c.execute("DELETE FROM group_members WHERE group_coupon=?", (g,))
        c.execute("DELETE FROM messages WHERE chat_type='group' AND chat_id=?", (g,))
    conn.commit()
    conn.close()
    return removed_users, removed_groups


# ----------------- Extra DB (for sidebar) -----------------
def get_all_users():
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT id, username FROM users ORDER BY username ASC")
    rows = c.fetchall()
    conn.close()
    return [{"id": r[0], "username": r[1]} for r in rows]

def get_user_profile(uid):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT id, username, email FROM users WHERE id=?", (uid,))
    row = c.fetchone()
    conn.close()
    if not row: return None
    return {"id": row[0], "username": row[1], "email": row[2]}

def get_user_dms(uid):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT chat_id FROM messages WHERE chat_type='dm' AND sender_id=?", (uid,))
    rows = c.fetchall()
    conn.close()
    peers = set()
    for (chatid,) in rows:
        if chatid and chatid.startswith("dm:"):
            _, pair = chatid.split(":")
            a, b = map(int, pair.split("_"))
            peers.add(b if a == uid else a)
    return list(peers)

def get_user_groups(uid):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT group_coupon FROM group_members WHERE user_id=?", (uid,))
    rows = c.fetchall()
    conn.close()
    return [r[0] for r in rows]


# ----------------- HTTP API -----------------
class APIHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args): return
    def _read_json(self):
        l = int(self.headers.get("Content-Length", 0))
        if l == 0: return {}
        return json.loads(self.rfile.read(l).decode())

    def _json_resp(self, obj, code=200):
        s = json.dumps(obj)
        self.send_response(code)
        self.send_header("Content-Type","application/json")
        self.end_headers()
        self.wfile.write(s.encode())

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path == "/api/register": self._register()
        elif parsed.path == "/api/login": self._login()
        elif parsed.path == "/api/forgot_password": self._forgot()
        elif parsed.path == "/api/create_group": self._create_group()
        elif parsed.path == "/api/join_group": self._join_group()
        elif parsed.path == "/api/history": self._history()
        elif parsed.path == "/api/users": self._users()
        elif parsed.path == "/api/my_profile": self._profile()
        else: self.send_error(404)

    def _register(self):
        b=self._read_json()
        if not b.get("username") or not b.get("email") or not b.get("password"):
            return self._json_resp({"error":"missing fields"},400)
        uid=create_user(b["username"], b["email"], b["password"])
        if not uid: return self._json_resp({"error":"user exists"},400)
        t=create_session(uid)
        self._json_resp({"ok":True,"token":t,"user_id":uid})

    def _login(self):
        b=self._read_json()
        row=get_user_by_username(b.get("username"))
        if not row or not verify_password(row[3], b.get("password","")):
            return self._json_resp({"error":"invalid creds"},400)
        t=create_session(row[0])
        self._json_resp({"ok":True,"token":t,"user_id":row[0]})

    def _forgot(self):
        b=self._read_json()
        row=get_user_by_username(b.get("username"))
        if not row: return self._json_resp({"error":"not found"},404)
        ph=hash_password(b["new_password"])
        conn=sqlite3.connect(DB_FILE,check_same_thread=False)
        conn.execute("UPDATE users SET password_hash=? WHERE id=?", (ph,row[0]))
        conn.commit(); conn.close()
        self._json_resp({"ok":True})

    def _create_group(self):
        b=self._read_json()
        coupon,exp=create_group(int(b.get("duration_minutes",30)))
        self._json_resp({"coupon":coupon,"expires_at":exp})

    def _join_group(self):
        b=self._read_json(); token=b.get("token")
        uid=auth_token(token)
        if not uid: return self._json_resp({"error":"invalid token"},401)
        active,grp_exp=group_exists_and_active(b["coupon"])
        if not active: return self._json_resp({"error":"expired group"},400)
        u=get_user_by_id(uid)
        exp=add_member_to_group(uid,u[1],b["coupon"],int(b.get("duration_minutes",30)))
        self._json_resp({"ok":True,"user_expires_at":exp,"group_expires_at":grp_exp})

    def _history(self):
        b=self._read_json()
        uid=auth_token(b.get("token"))
        if not uid: return self._json_resp({"error":"invalid token"},401)
        msgs=get_history(b["chat_type"], b["chat_id"])
        self._json_resp({"ok":True,"messages":msgs})

    def _users(self):
        b=self._read_json(); uid=auth_token(b.get("token"))
        if not uid: return self._json_resp({"error":"invalid token"},401)
        self._json_resp({"ok":True,"users":get_all_users()})

    def _profile(self):
        b=self._read_json(); uid=auth_token(b.get("token"))
        if not uid: return self._json_resp({"error":"invalid token"},401)
        p=get_user_profile(uid)
        p["dms"]=get_user_dms(uid); p["groups"]=get_user_groups(uid)
        self._json_resp({"ok":True,"profile":p})


def run_http():
    with socketserver.TCPServer(("0.0.0.0", HTTP_PORT), APIHandler) as httpd:
        print(f"HTTP on 0.0.0.0:{HTTP_PORT}")
        httpd.serve_forever()


# ----------------- WebSockets -----------------
def dm_chat_id(a,b): return f"dm:{min(a,b)}_{max(a,b)}"

async def ws_handler(ws,path):
    p=urlparse(path).path; q=parse_qs(urlparse(path).query)
    uid=auth_token(q.get("token",[None])[0])
    if not uid: return await ws.close()
    user=get_user_by_id(uid); uname=user[1]

    if p=="/ws/global":
        GLOBAL_SOCKS.add(ws); WS_META[ws]={"type":"global","uid":uid,"username":uname}
        await ws.send(json.dumps({"type":"history","messages":get_history("global","global")}))
        async for raw in ws:
            d=json.loads(raw); 
            if d.get("type")=="message":
                ts=save_message("global","global",uid,uname,d["text"])
                payload={"type":"message","chat_type":"global","data":{"username":uname,"text":d["text"],"timestamp":ts}}
                await asyncio.gather(*[w.send(json.dumps(payload)) for w in GLOBAL_SOCKS])
        GLOBAL_SOCKS.discard(ws)

    elif p=="/ws/dm":
        peer=q.get("peer_id",[None])[0]; chat=dm_chat_id(uid,int(peer))
        DM_SOCKS.setdefault(chat,set()).add(ws); WS_META[ws]={"type":"dm","chatid":chat,"uid":uid}
        await ws.send(json.dumps({"type":"history","messages":get_history("dm",chat)}))
        async for raw in ws:
            d=json.loads(raw)
            if d.get("type")=="message":
                ts=save_message("dm",chat,uid,uname,d["text"])
                payload={"type":"message","chat_type":"dm","chat_id":chat,"data":{"username":uname,"text":d["text"],"timestamp":ts}}
                await asyncio.gather(*[w.send(json.dumps(payload)) for w in DM_SOCKS.get(chat,set())])
        DM_SOCKS.get(chat,set()).discard(ws)

    elif p=="/ws/group":
        coupon=q.get("coupon",[None])[0]
        GROUP_SOCKS.setdefault(coupon,set()).add(ws); WS_META[ws]={"type":"group","coupon":coupon,"uid":uid}
        await ws.send(json.dumps({"type":"history","messages":get_history("group",coupon)}))
        async for raw in ws:
            d=json.loads(raw)
            if d.get("type")=="message":
                ts=save_message("group",coupon,uid,uname,d["text"])
                payload={"type":"message","chat_type":"group","chat_id":coupon,"data":{"username":uname,"text":d["text"],"timestamp":ts}}
                await asyncio.gather(*[w.send(json.dumps(payload)) for w in GROUP_SOCKS.get(coupon,set())])
        GROUP_SOCKS.get(coupon,set()).discard(ws)


# ----------------- Cleanup -----------------
async def cleanup():
    while True:
        users,groups=remove_expired()
        for g in groups:
            for w in GROUP_SOCKS.get(g,set()): await w.close()
            GROUP_SOCKS.pop(g,None)
        await asyncio.sleep(CLEANUP_INTERVAL)


# ----------------- Start -----------------
def start():
    init_db()
    threading.Thread(target=run_http,daemon=True).start()
    async def main():
        async with websockets.serve(ws_handler,"0.0.0.0",WS_PORT):
            print(f"WS on 0.0.0.0:{WS_PORT}")
            asyncio.create_task(cleanup())
            await asyncio.Future()
    asyncio.run(main())

if __name__=="__main__": start()
