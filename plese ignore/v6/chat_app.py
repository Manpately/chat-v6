# chat_app_v6.py
"""
V6 backend (updated with phone + manual password reset):
- REST:
    /api/register
    /api/login
    /api/forgot_check
    /api/update_user
    /api/create_group
    /api/join_group
    /api/history
- WebSocket:
    /ws/global?token=...
    /ws/dm?token=...&peer_id=<user_id>
    /ws/group?token=...&coupon=...
- SQLite DB: users, messages, groups, group_members
- Simple token sessions (in-memory)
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

# Config
DB_FILE = "v6_chat.db"
WS_PORT = 8000
HTTP_PORT = 8081
CLEANUP_INTERVAL = 5
PWD_HASH_ITER = 120_000

# In-memory sessions
SESSIONS = {}

# WebSocket state
GLOBAL_SOCKS = set()
DM_SOCKS = {}
GROUP_SOCKS = {}
WS_META = {}

# ----------------- DB helpers -----------------
def init_db():
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    # users (with phone)
    c.execute("""
    CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT UNIQUE,
        email TEXT UNIQUE,
        phone TEXT,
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

def now_ts():
    return int(time.time())

def hash_password(password, salt=None):
    if salt is None:
        salt = secrets.token_bytes(16)
    elif isinstance(salt, str):
        salt = bytes.fromhex(salt)
    dk = hashlib.pbkdf2_hmac('sha256', password.encode('utf-8'), salt, PWD_HASH_ITER)
    return salt.hex() + ':' + dk.hex()

def verify_password(stored_hash, password):
    try:
        salt_hex, dk_hex = stored_hash.split(':')
        salt = bytes.fromhex(salt_hex)
        expected = bytes.fromhex(dk_hex)
        test = hashlib.pbkdf2_hmac('sha256', password.encode('utf-8'), salt, PWD_HASH_ITER)
        return hmac.compare_digest(expected, test)
    except Exception:
        return False

# user ops
def create_user(username, email, phone, password):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    ph = hash_password(password)
    now = now_ts()
    try:
        c.execute("INSERT INTO users (username, email, phone, password_hash, created_at) VALUES (?, ?, ?, ?, ?)",
                  (username, email, phone, ph, now))
        conn.commit()
        uid = c.lastrowid
    except sqlite3.IntegrityError:
        uid = None
    conn.close()
    return uid

def get_user_by_username(username):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT id, username, email, phone, password_hash FROM users WHERE username=?", (username,))
    row = c.fetchone()
    conn.close()
    return row

def get_user_by_id(uid):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT id, username, email, phone FROM users WHERE id=?", (uid,))
    row = c.fetchone()
    conn.close()
    return row

def get_user_by_username_email_phone(username, email, phone):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT id, username, email, phone, password_hash FROM users WHERE username=? AND email=? AND phone=?",
              (username, email, phone))
    row = c.fetchone()
    conn.close()
    return row

def create_session(uid):
    token = secrets.token_urlsafe(32)
    SESSIONS[token] = {"user_id": uid, "created": now_ts()}
    return token

def auth_token(token):
    meta = SESSIONS.get(token)
    return meta["user_id"] if meta else None

# ----------------- Messages + Groups -----------------
def save_message(chat_type, chat_id, sender_id, sender_username, text):
    ts = now_ts()
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("INSERT INTO messages (chat_type, chat_id, sender_id, sender_username, text, timestamp) VALUES (?, ?, ?, ?, ?, ?)",
              (chat_type, chat_id, sender_id, sender_username, text, ts))
    conn.commit()
    conn.close()
    return ts

def get_history(chat_type, chat_id, limit=500):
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
    return (row[0] > now_ts()), row[0]

def add_member_to_group(uid, uname, coupon, duration_minutes):
    exp = now_ts() + int(duration_minutes) * 60
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("INSERT INTO group_members (group_coupon, user_id, username, expires_at) VALUES (?, ?, ?, ?)",
              (coupon, uid, uname, exp))
    conn.commit()
    conn.close()
    return exp

def remove_member(uid, coupon):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("DELETE FROM group_members WHERE group_coupon=? AND user_id=?", (coupon, uid))
    conn.commit()
    conn.close()

def get_group_members(coupon):
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    c = conn.cursor()
    c.execute("SELECT user_id, username, expires_at FROM group_members WHERE group_coupon=?", (coupon,))
    rows = c.fetchall()
    conn.close()
    return [{"user_id": r[0], "username": r[1], "expires_at": r[2]} for r in rows]

def expire_users_and_groups():
    removed_users, removed_groups = [], []
    ts = now_ts()
    conn = sqlite3.connect(DB_FILE, check_same_thread=False); c = conn.cursor()
    # expired members
    c.execute("SELECT user_id, username, group_coupon FROM group_members WHERE expires_at <= ?", (ts,))
    for uid, uname, coupon in c.fetchall():
        removed_users.append({"user_id": uid, "username": uname, "group_coupon": coupon})
    c.execute("DELETE FROM group_members WHERE expires_at <= ?", (ts,))
    # expired groups
    c.execute("SELECT coupon FROM groups WHERE expires_at <= ?", (ts,))
    for (coupon,) in c.fetchall():
        removed_groups.append(coupon)
    for coupon in removed_groups:
        c.execute("DELETE FROM groups WHERE coupon=?", (coupon,))
        c.execute("DELETE FROM group_members WHERE group_coupon=?", (coupon,))
        c.execute("DELETE FROM messages WHERE chat_type='group' AND chat_id=?", (coupon,))
    conn.commit(); conn.close()
    return removed_users, removed_groups

# ----------------- REST -----------------
class APIHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *a): return

    def _read_json(self):
        l = int(self.headers.get("Content-Length", 0))
        if l == 0: return {}
        return json.loads(self.rfile.read(l).decode("utf-8"))

    def _json_resp(self, obj, code=200):
        s=json.dumps(obj); self.send_response(code)
        self.send_header("Content-Type","application/json")
        self.end_headers(); self.wfile.write(s.encode("utf-8"))

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path=="/api/register": self._handle_register()
        elif parsed.path=="/api/login": self._handle_login()
        elif parsed.path=="/api/forgot_check": self._handle_forgot_check()
        elif parsed.path=="/api/update_user": self._handle_update_user()
        elif parsed.path=="/api/create_group": self._handle_create_group()
        elif parsed.path=="/api/join_group": self._handle_join_group()
        elif parsed.path=="/api/history": self._handle_history()
        else: self.send_response(404); self.end_headers()

    # ---- handlers ----
    def _handle_register(self):
        b=self._read_json()
        u,e,pn,pwd=b.get("username"),b.get("email"),b.get("phone"),b.get("password")
        if not u or not e or not pn or not pwd: return self._json_resp({"error":"missing"},400)
        uid=create_user(u,e,pn,pwd)
        if not uid: return self._json_resp({"error":"exists"},400)
        t=create_session(uid); return self._json_resp({"ok":True,"token":t,"user_id":uid})

    def _handle_login(self):
        b=self._read_json(); u,pwd=b.get("username"),b.get("password")
        if not u or not pwd: return self._json_resp({"error":"missing"},400)
        row=get_user_by_username(u)
        if not row: return self._json_resp({"error":"invalid"},400)
        uid,uname,em,ph,phash=row
        if not verify_password(phash,pwd): return self._json_resp({"error":"invalid"},400)
        t=create_session(uid); return self._json_resp({"ok":True,"token":t,"user_id":uid})

    def _handle_forgot_check(self):
        b=self._read_json(); u,e,p=b.get("username"),b.get("email"),b.get("phone")
        if not u or not e or not p: return self._json_resp({"error":"missing"},400)
        row=get_user_by_username_email_phone(u,e,p)
        if not row: return self._json_resp({"error":"no match"},404)
        _,uname,em,ph,_=row
        return self._json_resp({"ok":True,"user":{"username":uname,"email":em,"phone":ph,"password":"********"}})

    def _handle_update_user(self):
        b=self._read_json(); u,e,p,newpwd=b.get("username"),b.get("email"),b.get("phone"),b.get("new_password","")
        if not u or not e or not p: return self._json_resp({"error":"missing"},400)
        row=get_user_by_username(u)
        if not row: return self._json_resp({"error":"not found"},404)
        uid,_,_,_,phash=row
        conn=sqlite3.connect(DB_FILE,check_same_thread=False); c=conn.cursor()
        if newpwd.strip():
            nhash=hash_password(newpwd); c.execute("UPDATE users SET email=?,phone=?,password_hash=? WHERE id=?", (e,p,nhash,uid))
        else:
            c.execute("UPDATE users SET email=?,phone=? WHERE id=?", (e,p,uid))
        conn.commit(); conn.close()
        return self._json_resp({"ok":True})

    def _handle_create_group(self):
        b=self._read_json(); d=int(b.get("duration_minutes",30))
        coupon,exp=create_group(d); return self._json_resp({"coupon":coupon,"expires_at":exp})

    def _handle_join_group(self):
        b=self._read_json(); cpn=b.get("coupon"); tok=b.get("token"); d=int(b.get("duration_minutes",30))
        if not cpn or not tok: return self._json_resp({"error":"missing"},400)
        uid=auth_token(tok); 
        if not uid: return self._json_resp({"error":"bad token"},401)
        active,gexp=group_exists_and_active(cpn)
        if not active: return self._json_resp({"error":"bad coupon"},400)
        user=get_user_by_id(uid); uname=user[1]
        exp=add_member_to_group(uid,uname,cpn,d)
        msgs=get_history("group",cpn); members=get_group_members(cpn)
        return self._json_resp({"ok":True,"user_expires_at":exp,"group_expires_at":gexp,"messages":msgs,"members":members})

    def _handle_history(self):
        b=self._read_json(); ct,cid,tok=b.get("chat_type"),b.get("chat_id"),b.get("token")
        if not ct or not cid or not tok: return self._json_resp({"error":"missing"},400)
        uid=auth_token(tok); 
        if not uid: return self._json_resp({"error":"bad token"},401)
        msgs=get_history(ct,cid); return self._json_resp({"ok":True,"messages":msgs})

# ----------------- WebSocket Handlers -----------------
def dm_chat_id(a,b): a,b=int(a),int(b); return f"dm:{a}_{b}" if a<b else f"dm:{b}_{a}"

async def broadcast_global(payload):
    dead=[]; 
    for w in GLOBAL_SOCKS.copy():
        try: await w.send(payload)
        except: dead.append(w)
    for w in dead: GLOBAL_SOCKS.discard(w); WS_META.pop(w,None)

async def broadcast_dm(cid,payload):
    conns=DM_SOCKS.get(cid,set()).copy(); dead=[]
    for w in conns:
        try: await w.send(payload)
        except: dead.append(w)
    for w in dead: conns.discard(w); WS_META.pop(w,None)
    DM_SOCKS[cid]=conns

async def broadcast_group(cpn,payload):
    conns=GROUP_SOCKS.get(cpn,set()).copy(); dead=[]
    for w in conns:
        try: await w.send(payload)
        except: dead.append(w)
    for w in dead: conns.discard(w); WS_META.pop(w,None)
    GROUP_SOCKS[cpn]=conns

async def ws_handler(ws,path):
    parsed=urlparse(path); p=parsed.path; params=parse_qs(parsed.query)
    tok=params.get("token",[None])[0]; uid=auth_token(tok)
    if not uid: await ws.send(json.dumps({"type":"error","message":"bad token"})); return await ws.close()
    user=get_user_by_id(uid); uname=user[1]

    if p.startswith("/ws/global"):
        GLOBAL_SOCKS.add(ws); WS_META[ws]={"type":"global","uid":uid,"username":uname}
        await ws.send(json.dumps({"type":"history","chat_type":"global","chat_id":"global","messages":get_history("global","global")}))
        try:
            async for raw in ws:
                try: d=json.loads(raw)
                except: continue
                if d.get("type")=="message":
                    text=d.get("text",""); ts=save_message("global","global",uid,uname,text)
                    payload=json.dumps({"type":"message","chat_type":"global","chat_id":"global","data":{"username":uname,"text":text,"timestamp":ts}})
                    await broadcast_global(payload)
        except websockets.ConnectionClosed: pass
        finally: GLOBAL_SOCKS.discard(ws); WS_META.pop(ws,None)

    elif p.startswith("/ws/dm"):
        peer=params.get("peer_id",[None])[0]
        if not peer: return await ws.close()
        cid=dm_chat_id(uid,peer)
        DM_SOCKS.setdefault(cid,set()).add(ws); WS_META[ws]={"type":"dm","uid":uid,"username":uname,"chatid":cid}
        await ws.send(json.dumps({"type":"history","chat_type":"dm","chat_id":cid,"messages":get_history("dm",cid)}))
        try:
            async for raw in ws:
                try: d=json.loads(raw)
                except: continue
                if d.get("type")=="message":
                    text=d.get("text",""); ts=save_message("dm",cid,uid,uname,text)
                    payload=json.dumps({"type":"message","chat_type":"dm","chat_id":cid,"data":{"username":uname,"text":text,"timestamp":ts}})
                    await broadcast_dm(cid,payload)
        except websockets.ConnectionClosed: pass
        finally: DM_SOCKS.get(cid,set()).discard(ws); WS_META.pop(ws,None)

    elif p.startswith("/ws/group"):
        cpn=params.get("coupon",[None])[0]
        if not cpn: return await ws.close()
        conn=sqlite3.connect(DB_FILE,check_same_thread=False); c=conn.cursor()
        c.execute("SELECT expires_at FROM group_members WHERE user_id=? AND group_coupon=?", (uid,cpn))
        row=c.fetchone(); conn.close()
        if not row or row[0]<=now_ts(): return await ws.close()
        GROUP_SOCKS.setdefault(cpn,set()).add(ws); WS_META[ws]={"type":"group","uid":uid,"username":uname,"coupon":cpn}
        await ws.send(json.dumps({"type":"history","chat_type":"group","chat_id":cpn,"messages":get_history("group",cpn)}))
        try:
            async for raw in ws:
                try: d=json.loads(raw)
                except: continue
                if d.get("type")=="message":
                    text=d.get("text",""); ts=save_message("group",cpn,uid,uname,text)
                    payload=json.dumps({"type":"message","chat_type":"group","chat_id":cpn,"data":{"username":uname,"text":text,"timestamp":ts}})
                    await broadcast_group(cpn,payload)
        except websockets.ConnectionClosed: pass
        finally: GROUP_SOCKS.get(cpn,set()).discard(ws); WS_META.pop(ws,None)

async def cleanup_loop():
    while True:
        await asyncio.sleep(CLEANUP_INTERVAL)
        users,groups=expire_users_and_groups()
        for u in users:
            cpn=u["group_coupon"]; payload=json.dumps({"type":"system","message":f"{u['username']} expired"})
            await broadcast_group(cpn,payload)
        for g in groups:
            payload=json.dumps({"type":"system","message":f"Group {g} expired"})
            await broadcast_group(g,payload)

# ----------------- Services -----------------
def run_http_server():
    Handler=APIHandler
    with socketserver.TCPServer(("localhost",HTTP_PORT),Handler) as httpd:
        print(f"HTTP on http://localhost:{HTTP_PORT}"); httpd.serve_forever()

def start_services():
    init_db()
    threading.Thread(target=run_http_server,daemon=True).start()
    loop=asyncio.get_event_loop()
    loop.create_task(cleanup_loop())
    loop.run_until_complete(websockets.serve(ws_handler,"localhost",WS_PORT))
    print(f"WebSocket on ws://localhost:{WS_PORT}"); loop.run_forever()

if __name__=="__main__":
    start_services()
