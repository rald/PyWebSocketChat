import asyncio
from datetime import datetime
import json
import logging
import sqlite3
import websockets
from websockets.exceptions import InvalidMessage

# Force silence on the internal protocol logging hierarchies
logging.getLogger('websockets.server').setLevel(logging.CRITICAL)
logging.getLogger('websockets.asyncio.server').setLevel(logging.CRITICAL)

connected_clients = set()

# --- MODEL (SQLite Storage Engine) ---
class MessageModel:
    def __init__(self, db_path="chat.db"):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    nickname TEXT NOT NULL,
                    message_text TEXT NOT NULL,
                    created_date TEXT NOT NULL,
                    created_time TEXT NOT NULL
                )
            """)
            conn.commit()

    def add_message(self, name, text):
        cleaned_name = name.strip()[:32] or "Anonymous"
        cleaned_text = text.strip()
        
        if len(cleaned_text) > 512:
            return {"status": "error", "message": "Message exceeds 512 character limit."}
        
        if cleaned_text:
            now = datetime.now()
            date_str = now.strftime("%Y-%m-%d")
            time_str = now.strftime("%H:%M:%S")
            
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                cursor.execute(
                    "INSERT INTO messages (nickname, message_text, created_date, created_time) VALUES (?, ?, ?, ?)",
                    (cleaned_name, cleaned_text, date_str, time_str)
                )
                conn.commit()
            
            formatted_msg = f"[{time_str}] {cleaned_name}: {cleaned_text}"
            return {"status": "success", "message": formatted_msg, "date": date_str}
            
        return {"status": "error", "message": "Empty message"}

    def get_grouped_history(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.cursor()
            cursor.execute("SELECT nickname, message_text, created_date, created_time FROM messages ORDER BY created_date ASC, created_time ASC")
            rows = cursor.fetchall()
            
            history = {}
            for row in rows:
                date = row["created_date"]
                if date not in history:
                    history[date] = []
                history[date].append(f"[{row['created_time']}] {row['nickname']}: {row['message_text']}")
            return history

model = MessageModel()

# --- CONTROLLER / ROUTER ---
async def handler(websocket):
    connected_clients.add(websocket)
    try:
        async for raw_message in websocket:
            try:
                data = json.loads(raw_message)
                action = data.get("action")
                
                if action == "add_message":
                    payload = data.get("payload", {})
                    nickname = str(payload.get("nickname", "Anonymous"))
                    text = str(payload.get("text", ""))
                    
                    result = model.add_message(nickname, text)
                    
                    if result["status"] == "success":
                        broadcast_payload = json.dumps({
                            "type": "NEW_MESSAGE",
                            "data": result
                        })
                        websockets.broadcast(connected_clients, broadcast_payload)
                    else:
                        await websocket.send(json.dumps({
                            "type": "VALIDATION_FAILED",
                            "data": result["message"]
                        }))
                
                elif action == "fetch_history":
                    history_data = model.get_grouped_history()
                    await websocket.send(json.dumps({
                        "type": "HISTORY_SYNC",
                        "data": history_data
                    }))
                        
            except json.JSONDecodeError:
                await websocket.send(json.dumps({"type": "ERROR", "data": "Invalid JSON"}))
                
    except websockets.ConnectionClosed:
        pass
    finally:
        connected_clients.remove(websocket)

# Wrapper to safely drop non-websocket scan connections before they throw tracebacks
async def safe_connection_wrapper(websocket):
    try:
        await handler(websocket)
    except InvalidMessage:
        # Silently absorb malformed HTTP headers/TCP health pings from lighttpd
        pass
    except Exception:
        pass

async def main():
    # Pass our wrapper to intercept handshakes gracefully
    async with websockets.serve(safe_connection_wrapper, "0.0.0.0", 8765):
        print("Multi-client WebSocket SQLite server running on ws://0.0.0.0:8765")
        await asyncio.Future()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nServer shut down cleanly via operator control.")
