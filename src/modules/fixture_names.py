import json
from pathlib import Path

teams, leagues = json.loads(Path(__file__).with_suffix(".json").read_text(encoding="utf8"))
