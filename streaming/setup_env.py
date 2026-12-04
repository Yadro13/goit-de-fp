import os
from pathlib import Path
from secrets import token_urlsafe


path = Path(__file__).resolve().parents[1] / ".env"
try:
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
except FileExistsError:
    print("Using the existing local .env")
else:
    with os.fdopen(descriptor, "w", encoding="ascii") as output:
        for name in ("MYSQL_ROOT_PASSWORD", "MYSQL_PASSWORD"):
            output.write(f"{name}={token_urlsafe(24)}\n")
    print("Created .env with local MySQL credentials")
