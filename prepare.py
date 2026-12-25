from pathlib import Path
from secrets import token_hex

if not Path(".env").exists():
    with open(".env", "x", encoding="ascii") as f:
        print("DB_PASSWORD=" + token_hex(24), file=f)
Path("work/docker-output").mkdir(parents=True, exist_ok=True)
print("Параметры Docker Compose готовы.")
