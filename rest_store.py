"""Rest timers that survive a restart (v2.66.0).

Measured 18 Dec: every deploy wiped the in-memory rests, so each boot went
straight back to sources that had just told us to slow down. LinkedIn answered
the next boots with 429 after 3 and then after 1 request; Workday's first sweep
after every boot drew ~465 refusals. Rests are kept in memory as monotonic
times (what the code and tests compare against) and written here as wall-clock
times next to the database, on the Railway volume.
"""
import json
import logging
import os
import time

from config import settings

logger = logging.getLogger("scoutpilot.rest")


def _path() -> str:
    return os.path.join(os.path.dirname(settings.database_path) or ".", "rest_state.json")


def _read() -> dict:
    try:
        with open(_path()) as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def save(name: str, states: dict) -> None:
    """states: {key: {"until": monotonic, "strikes": int, ...}}. Never raises."""
    try:
        offset = time.time() - time.monotonic()
        data = _read()
        data[name] = {str(k): dict(v, until=float(v.get("until", 0.0)) + offset)
                      for k, v in states.items() if isinstance(v, dict)}
        tmp = _path() + ".tmp"
        with open(tmp, "w") as f:
            json.dump(data, f)
        os.replace(tmp, _path())
    except Exception as e:  # a lost rest is a nuisance, never a crash
        logger.warning(f"[Rest] could not save {name}: {e}")


def load(name: str) -> dict:
    """The saved states for name, 'until' turned back into monotonic time."""
    offset = time.time() - time.monotonic()
    out = {}
    for k, v in (_read().get(name) or {}).items():
        if isinstance(v, dict):
            out[k] = dict(v, until=float(v.get("until", 0.0)) - offset)
    if out:
        resting = sum(1 for v in out.values() if v["until"] > time.monotonic())
        logger.info(f"[Rest] {name}: restored {len(out)} entries, {resting} still resting")
    return out
