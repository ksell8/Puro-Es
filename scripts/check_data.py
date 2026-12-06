"""
Sanity-check the generated site data before it is deployed.

Usage: python3 scripts/check_data.py [PREVIOUS_TITLES_JSON [PREVIOUS_META_JSON]]

Fails (exit 1) if data/titles.json is not a non-empty JSON list of titles,
if data/meta.json's total doesn't match it, or, when the previously
published titles.json is given, if the new file has lost more than half of
its titles (e.g. Watchmode errors cut the title lists short), so a broken
update never replaces the live data. When the previously published
meta.json is given too, it is printed next to the new one for comparison.
"""

import json
import sys
from pathlib import Path

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
MIN_KEEP_RATIO = 0.5


def fail(msg: str) -> None:
    print(f"::error::{msg}")
    sys.exit(1)


def main() -> None:
    titles = json.loads((DATA_DIR / "titles.json").read_text(encoding="utf-8"))
    meta = json.loads((DATA_DIR / "meta.json").read_text(encoding="utf-8"))

    if not isinstance(titles, list) or not titles:
        fail("data/titles.json is empty or not a list")
    for i, t in enumerate(titles):
        if not isinstance(t, dict) or not t.get("title") or not t.get("services"):
            fail(f"data/titles.json entry {i} has no title or services: {t!r:.200}")
    if meta.get("total") != len(titles):
        fail(f"data/meta.json total {meta.get('total')} != {len(titles)} titles")
    if not meta.get("updated"):
        fail("data/meta.json has no 'updated' date")

    if len(sys.argv) > 1 and Path(sys.argv[1]).exists():
        previous = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
        if len(titles) < MIN_KEEP_RATIO * len(previous):
            fail(
                f"titles dropped from {len(previous)} to {len(titles)} "
                f"(more than {int((1 - MIN_KEEP_RATIO) * 100)}%); refusing to publish"
            )
        print(f"Previous: {len(previous)} titles")

    if len(sys.argv) > 2 and Path(sys.argv[2]).exists():
        previous_meta = json.loads(Path(sys.argv[2]).read_text(encoding="utf-8"))
        print(f"Previous meta.json: {json.dumps(previous_meta, ensure_ascii=False)}")
        print(f"New meta.json:      {json.dumps(meta, ensure_ascii=False)}")

    print(f"OK: {len(titles)} titles, updated {meta['updated']}")


if __name__ == "__main__":
    main()
