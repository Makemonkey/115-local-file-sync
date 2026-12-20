import os

import uvicorn

from .db import Database


def main():
    db = Database()
    config = db.get_config()

    os.chmod(db.path, 0o600)
    uvicorn.run(
        "app.main:app",
        host=os.environ.get("SYNC115_HOST") or config["server"]["host"],
        port=int(os.environ.get("SYNC115_PORT") or config["server"]["port"]),
        log_level=config["advanced"]["log_level"].lower(),
        proxy_headers=True,
        forwarded_allow_ips="*",
    )


if __name__ == "__main__":
    main()
