import json
import os
import sqlite3
import urllib.request

port = int(os.environ.get("SYNC115_PORT") or 8080)
database = os.path.join(os.environ.get("SYNC115_DATA_DIR", "/data"), "sync115.db")
try:
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    row = connection.execute("SELECT value FROM meta WHERE key='config'").fetchone()
    connection.close()
    if row and not os.environ.get("SYNC115_PORT"):
        port = int(json.loads(row[0])["server"]["port"])
except Exception:
    pass

urllib.request.urlopen(f"http://127.0.0.1:{port}/api/health", timeout=3)
