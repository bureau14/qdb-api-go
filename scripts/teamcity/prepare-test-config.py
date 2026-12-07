#!/usr/bin/env python3
"""Preserve shared daemon defaults with a valid Go API test refresh interval."""

import json
from pathlib import Path


root = Path(__file__).resolve().parents[2]
configuration = json.loads((root / "scripts/tests/setup/default.qdbd.cfg").read_text())
configuration.setdefault("global", {}).setdefault("cluster", {})["statistics_refresh_interval"] = 1000
output = root / "test-reports/qdbd-test-config.json"
output.parent.mkdir(parents=True, exist_ok=True)
output.write_text(json.dumps(configuration, indent=4) + "\n")
print(f"Prepared {output} with statistics_refresh_interval=1000 ms")
