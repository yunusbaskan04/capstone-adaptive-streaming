"""Narrator log: human-readable, timestamped lines for every component.

Each line goes to the terminal (coloured by component) and, if a file is set,
to events.jsonl in the run folder, so the timeline viewer can replay the run.
Several processes (controller, replay) may append to the same file.
"""
from __future__ import annotations

import json
import os
import sys
import time

COLORS = {"run": "37", "replay": "36", "kafka": "35", "spark": "33", "policy": "32", "restart": "31", "check": "34", "lab": "97"}
_file = os.environ.get("CAPSTONE_EVENTS")
_t0 = float(os.environ.get("CAPSTONE_T0", "0")) or time.time()
_quiet = set()


def set_file(path: str, t0: float | None = None) -> None:
    """Point this process (and its children, via env) at an events file."""
    global _file, _t0
    _file = str(path)
    os.environ["CAPSTONE_EVENTS"] = _file
    if t0 is not None:
        _t0 = t0
        os.environ["CAPSTONE_T0"] = str(t0)


def quiet(*components: str) -> None:
    """Keep logging these components to file but not to the terminal (busy runs)."""
    _quiet.update(components)


def say(component: str, msg: str, **data) -> None:
    now = time.time()
    rel = now - _t0
    if component not in _quiet:
        color = COLORS.get(component, "37")
        tty = sys.stdout.isatty()
        tag = f"\033[{color}m[{component:<7}]\033[0m" if tty else f"[{component:<7}]"
        print(f"{time.strftime('%H:%M:%S', time.localtime(now))} +{rel:7.2f}s {tag} {msg}", flush=True)
    if _file:
        with open(_file, "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": round(now, 3), "t": round(rel, 3), "c": component, "msg": msg, **data}, default=str) + "\n")
