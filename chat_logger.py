import os
import sqlite3
import time
from urllib.parse import unquote_plus
from dotenv import load_dotenv
import requests

load_dotenv()

URL = os.getenv("ENDPOINT")
POLL_INTERVAL = 0.5 # how often to poll every second.
STALE_AFTER = 10 # How many failed polls required to force a reconnect.
TIMEOUT = (3, 5) # connect, read

SESSION_ID = os.getenv("SESSION_ID")
ACCOUNT_ID = os.getenv("ACCOUNT_ID")
DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "chat.db")

HEADERS = {
    "Origin": "https://www.geo-fs.com",
    "Referer": "https://www.geo-fs.com/geofs.php",
    "User-Agent": "Mozilla/5.0",
}


def body(my_id, last_msg_id):
    return {
        "origin": "https://www.geo-fs.com",
        "acid": ACCOUNT_ID,
        "sid": SESSION_ID,
        "id": my_id,
        "ac": 1,
        "co": [0.0] * 6,
        "ve": [0.0] * 6,
        "st": {"gr": 1, "as": 0},
        "ro": {"ad": 0},
        "ti": int(time.time() * 1000),
        "m": "",
        "ci": last_msg_id,
    }


class Client:
    def __init__(self):
        self.http = None
        self.my_id = None
        self.last_msg_id = 0

    def post(self, my_id, last_msg_id):
        r = self.http.post(
            URL,
            json=body(my_id, last_msg_id),
            timeout=TIMEOUT,
            cookies={"PHPSESSID": SESSION_ID}, headers=HEADERS
        )
        r.raise_for_status()
        return r.json()

    def handshake(self):
        """Fresh HTTP session + new myId/lastMsgId. Raises on failure."""
        if self.http:
            self.http.close()
        self.http = requests.Session()
        self.my_id = None
        first = self.post("", 0)
        second = self.post(first.get("myId"), 0)
        self.my_id = second.get("myId")
        self.last_msg_id = second.get("lastMsgId") or 0
        print(f"[handshake] myId={self.my_id} lastMsgId={self.last_msg_id}")

    def poll(self):
        """Returns new chat messages. Raises on failure."""
        resp = self.post(self.my_id, self.last_msg_id)
        self.my_id = resp.get("myId") or self.my_id
        self.last_msg_id = resp.get("lastMsgId") or self.last_msg_id
        server_time = resp.get("serverTime", time.time() * 1000) / 1000
        msgs = resp.get("chatMessages") or []
        for m in msgs:
            m["serverTime"] = server_time
            m["msg"] = unquote_plus(m.get("msg") or "")
        return msgs


def open_db():
    os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)), exist_ok=True)
    db = sqlite3.connect(DB_PATH)
    db.execute("""
        CREATE TABLE IF NOT EXISTS chat_messages (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            account_id  TEXT,
            callsign    TEXT,
            message     TEXT,
            server_time REAL,
            logged_at   REAL
        )""")
    db.commit()
    return db


def main():
    db = open_db()
    client = Client()
    errors = STALE_AFTER  # forces a handshake on the first tick

    next_tick = time.monotonic()
    while True:
        try:
            if errors >= STALE_AFTER:
                print(f"[stale] {errors} errors, re-handshaking")
                client.handshake()
                errors = 0

            msgs = client.poll()
            errors = 0
            if msgs:
                now = time.time()
                db.executemany(
                    "INSERT INTO chat_messages (account_id, callsign, message, server_time, logged_at)"
                    " VALUES (?, ?, ?, ?, ?)",
                    [(str(m.get("acid")), m.get("cs"), m["msg"], m["serverTime"], now) for m in msgs],
                )
                db.commit()
                for m in msgs:
                    print(f"{m.get('cs')} ({m.get('acid')}): {m['msg']}")

        except (requests.RequestException, ValueError) as e:
            errors += 1
            print(f"[error {errors}/{STALE_AFTER}] {type(e).__name__}: {e}")

        next_tick += POLL_INTERVAL
        now = time.monotonic()
        if next_tick < now:
            next_tick = now
        time.sleep(next_tick - now)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass