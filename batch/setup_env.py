import base64
import os
from pathlib import Path
from secrets import token_bytes, token_urlsafe


path = Path(__file__).with_name(".env")
try:
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
except FileExistsError:
    print("Using the existing batch/.env")
else:
    with os.fdopen(descriptor, "w", encoding="ascii") as output:
        output.write(f"BATCH_POSTGRES_PASSWORD={token_urlsafe(24)}\n")
        output.write(f"BATCH_FERNET_KEY={base64.urlsafe_b64encode(token_bytes(32)).decode('ascii')}\n")
    print("Created batch/.env with local Airflow credentials")
