#!/usr/bin/env python3
"""Refuse em dashes (U+2014) and en dashes (U+2013) in the Russian docs.

Not a style whim. Russian typography here uses the hyphen, the colon, the comma and
parentheses; a stray em dash in a hand-written paragraph is the single most reliable
tell that a sentence came out of a language model rather than out of a person.

English files are exempt: an em dash is ordinary punctuation there.
"""

import sys
from pathlib import Path

# Escapes, not literals. A file that forbids a character should not contain it, and ruff's
# RUF001 (ambiguous unicode) said so on the first run.
FORBIDDEN = {"\u2014": "U+2014 EM DASH", "\u2013": "U+2013 EN DASH"}
RUSSIAN_PATHS = ("docs/", "WORKLOG.md")


def main(argv: list[str]) -> int:
    failures = 0
    for name in argv:
        path = Path(name)
        if not any(name.startswith(prefix) for prefix in RUSSIAN_PATHS):
            continue
        if not path.is_file():
            continue
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            for char, label in FORBIDDEN.items():
                col = line.find(char)
                if col >= 0:
                    print(f"{name}:{lineno}:{col + 1}: {label} is not allowed in Russian text")
                    failures += 1
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
