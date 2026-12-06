"""
Diagnose the Watchmode / TMDB API keys without printing them.

Prints, as GitHub Actions annotations: each key's length and whether it
contains anything other than letters, digits, '.', '-' and '_' (a sign of a
pasting/encoding problem), Watchmode's quota usage (/status/), a one-title
probe of Netflix's list, and whether TMDB accepts the token. Never fails the
run; it only reports.
"""

import os
import re
import sys

import requests

sys.path.insert(0, os.path.dirname(__file__))
from update import (  # noqa: E402  (reads and cleans the keys the same way)
    TMDB_BASE,
    TMDB_BEARER_TOKEN,
    WATCHMODE_API_KEY,
    WATCHMODE_BASE,
)


def note(msg: str) -> None:
    print(f"::notice title=check_keys.py::{msg}")


def describe(name: str, value: str) -> None:
    odd = sorted({c for c in value if not re.match(r"[A-Za-z0-9._-]", c)})
    shown = ", ".join(repr(c) if c.isprintable() and c != " " else f"U+{ord(c):04X}" for c in odd)
    note(f"{name}: {len(value)} characters" + (f"; unexpected characters: {shown}" if odd else "; only letters/digits/.-_"))


def safe(text: str) -> str:
    return text.replace(WATCHMODE_API_KEY, "***").replace(TMDB_BEARER_TOKEN, "***")[:300]


describe("WATCHMODE_API_KEY", WATCHMODE_API_KEY)
describe("TMDB_BEARER_TOKEN", TMDB_BEARER_TOKEN)

try:
    r = requests.get(f"{WATCHMODE_BASE}/status/", params={"apiKey": WATCHMODE_API_KEY}, timeout=30)
    note(f"Watchmode /status/: HTTP {r.status_code}: {safe(r.text)}")
except requests.RequestException as exc:
    note(f"Watchmode /status/ failed: {type(exc).__name__}")

PROBES = (
    ("without languages", {}),
    ("languages=es,en", {"languages": "es,en"}),
    ("languages=ES,EN", {"languages": "ES,EN"}),
    ("languages=es", {"languages": "es"}),
    ("languages=en", {"languages": "en"}),
)
for label, extra in PROBES:
    try:
        r = requests.get(
            f"{WATCHMODE_BASE}/list-titles/",
            params={"apiKey": WATCHMODE_API_KEY, "source_ids": 203, "types": "movie,tv_series", "limit": 1, **extra},
            timeout=30,
        )
        body = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
        summary = {k: body.get(k) for k in ("total_results", "total_pages", "success", "statusCode", "statusMessage") if k in body}
        note(f"Watchmode list-titles Netflix {label}: HTTP {r.status_code}, {summary or safe(r.text)}")
    except (requests.RequestException, ValueError) as exc:
        note(f"Watchmode list-titles probe failed: {type(exc).__name__}")

try:
    r = requests.get(
        f"{TMDB_BASE}/configuration",
        headers={"Authorization": f"Bearer {TMDB_BEARER_TOKEN}", "accept": "application/json"},
        timeout=30,
    )
    note(f"TMDB /configuration: HTTP {r.status_code}" + ("" if r.ok else f": {safe(r.text)}"))
except requests.RequestException as exc:
    note(f"TMDB check failed: {type(exc).__name__}")
