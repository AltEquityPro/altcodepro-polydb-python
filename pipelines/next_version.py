#!/usr/bin/env python3
"""Decide the version to publish and write it into pyproject.toml and src/polydb/__init__.py; prints it.

A version in pyproject.toml that is higher than the one on PyPI was set by a person and is kept.
Otherwise the patch number after the newest PyPI release is used."""
import json
import re
import sys
import urllib.request

PYPI = "https://pypi.org/pypi/altcodepro-polydb-python/json"
FILES = (("pyproject.toml", r'(?m)^(version\s*=\s*")([^"]+)(")'),
         ("src/polydb/__init__.py", r'(?m)^(__version__\s*=\s*")([^"]+)(")'))


def parts(version):
    if not re.fullmatch(r"\d+\.\d+\.\d+", version):
        sys.exit(f"version {version!r} is not MAJOR.MINOR.PATCH")
    return tuple(int(n) for n in version.split("."))


def next_version(local, released):
    """local: version in pyproject.toml; released: every version PyPI has ever seen."""
    newest = max((parts(v) for v in released if re.fullmatch(r"\d+\.\d+\.\d+", v)), default=(0, 0, 0))
    if parts(local) > newest:
        return local
    return "%d.%d.%d" % (newest[0], newest[1], newest[2] + 1)


def main():
    with urllib.request.urlopen(PYPI, timeout=30) as r:
        released = list(json.load(r)["releases"])
    texts = {name: open(name, encoding="utf-8").read() for name, _ in FILES}
    found = re.search(FILES[0][1], texts["pyproject.toml"])
    version = next_version(found.group(2), released)
    for name, pattern in FILES:
        new, count = re.subn(pattern, lambda m: m.group(1) + version + m.group(3), texts[name], count=1)
        if count != 1:
            sys.exit(f"no version line in {name}")
        with open(name, "w", encoding="utf-8") as f:
            f.write(new)
    print(version)


if __name__ == "__main__":
    main()
