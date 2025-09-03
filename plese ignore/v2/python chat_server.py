# chat_app.py
import asyncio
import websockets
import http.server
import socketserver
import threading

# ---------------- WebSocket Chat Server ----------------
clients = set()

async def chat_handler(websocket):
    clients.add(websocket)
    print("🔗 Client connected. Total:", len(clients))
    try:
        async for message in websocket:
            print("📨 Received:", message)
            # Broadcast to all other clients
            dead_clients = []
            for client in clients:
                if client != websocket:
                    try:
                        await client.send(message)
                    except:
                        dead_clients.append(client)
            # Clean up closed clients
            for dc in dead_clients:
                clients.remove(dc)
    finally:
        clients.remove(websocket)
        print("❌ Client disconnected. Total:", len(clients))

async def run_chat_server():
    async with websockets.serve(chat_handler, "localhost", 8000):
        print("✅ Chat server running on ws://localhost:8000")
        await asyncio.Future()  # Run forever

# ---------------- HTTP File Server ----------------
class Handler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        return  # silence HTTP logs

def run_http_server():
    with socketserver.TCPServer(("localhost", 8081), Handler) as httpd:
        print("✅ HTTP server running on http://localhost:8081")
        httpd.serve_forever()

# ---------------- Main Entry ----------------
if __name__ == "__main__":
    threading.Thread(target=run_http_server, daemon=True).start()
    asyncio.run(run_chat_server())
