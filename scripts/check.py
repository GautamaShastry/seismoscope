"""Run the full local quality gate: the same checks CI runs.

Usage:
    python scripts/check.py          # verify (no changes)
    python scripts/check.py --fix    # apply safe lint fixes and formatting first

Steps: ruff lint, ruff format check, mypy (strict), unit tests (mock only;
live tests stay skipped unless SEISMOSCOPE_LIVE_TESTS=1 is set explicitly).
Exits non-zero if any step fails; every step runs so all problems are shown.
"""

from __future__ import annotations

import subprocess
import sys

PY = sys.executable


def main() -> int:
    fix = "--fix" in sys.argv[1:]
    steps: list[tuple[str, list[str]]] = []
    if fix:
        steps += [
            ("ruff fix", [PY, "-m", "ruff", "check", ".", "--fix"]),
            ("ruff format", [PY, "-m", "ruff", "format", "."]),
        ]
    steps += [
        ("ruff lint", [PY, "-m", "ruff", "check", "."]),
        ("ruff format check", [PY, "-m", "ruff", "format", "--check", "."]),
        ("mypy", [PY, "-m", "mypy"]),
        ("unit tests", [PY, "-m", "unittest", "discover", "-s", "tests", "-t", "."]),
    ]
    failed: list[str] = []
    for name, cmd in steps:
        print(f"\n=== {name} ===", flush=True)
        if subprocess.run(cmd, check=False).returncode != 0:  # noqa: S603 - fixed argv, no shell
            failed.append(name)
    print("\n=== summary ===")
    if failed:
        print("FAILED: " + ", ".join(failed))
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
