# chat_app.py
import asyncio
import websockets
import http.server
import socketserver
import threading
import json

clients = {}  # {websocket: username}

async def chat_handler(websocket):
    try:
        # First message must be username
        username = await websocket.recv()
        clients[websocket] = username
        print(f"✅ {username} joined. Total users: {len(clients)}")

        # Send updated user list to all
        await broadcast_user_list()

        async for message in websocket:
            print(f"📨 {username}: {message}")
            payload = {"username": username, "text": message}
            await broadcast_message(payload, sender=websocket)

    except websockets.ConnectionClosed:
        pass
    finally:
        if websocket in clients:
            print(f"❌ {clients[websocket]} left.")
            del clients[websocket]
            await broadcast_user_list()

async def broadcast_message(payload, sender=None):
    msg = json.dumps({"type": "message", "data": payload})
    dead_clients = []
    for client in clients:
        if client != sender:
            try:
                await client.send(msg)
            except:
                dead_clients.append(client)
    for dc in dead_clients:
        if dc in clients:
            del clients[dc]

async def broadcast_user_list():
    users = list(clients.values())
    msg = json.dumps({"type": "users", "data": users})
    dead_clients = []
    for client in clients:
        try:
            await client.send(msg)
        except:
            dead_clients.append(client)
    for dc in dead_clients:
        if dc in clients:
            del clients[dc]

async def run_chat_server():
    async with websockets.serve(chat_handler, "localhost", 8000):
        print("✅ Chat server running on ws://localhost:8000")
        await asyncio.Future()

class Handler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        return

def run_http_server():
    with socketserver.TCPServer(("localhost", 8081), Handler) as httpd:
        print("✅ HTTP server running on http://localhost:8081")
        httpd.serve_forever()

if __name__ == "__main__":
    threading.Thread(target=run_http_server, daemon=True).start()
    asyncio.run(run_chat_server())
