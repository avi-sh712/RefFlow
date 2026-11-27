"""Check the current release and upload it to PyPI using Twine's token prompt."""

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys
import tomllib


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="check files and exit")
    parser.add_argument("--verbose", action="store_true", help="show PyPI's upload response")
    parser.add_argument("--token-stdin", action="store_true",
                        help="read the PyPI token from a pipe for this upload")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    with (root / "pyproject.toml").open("rb") as config:
        project = tomllib.load(config)["project"]
    release = f"{project['name']}-{project['version']}"
    files = [root / "dist" / (release + suffix)
             for suffix in ("-py3-none-any.whl", ".tar.gz")]
    for path in files:
        if not path.is_file():
            parser.exit(1, f"Missing {path.name}. Build the release with python -m build first.\n")
    twine = [sys.executable, "-m", "twine"]
    check = subprocess.run([*twine, "check", "--strict", *files])
    if args.check or check.returncode:
        return check.returncode
    env = None
    if args.token_stdin:
        if sys.stdin.isatty():
            parser.exit(2, "Pipe the token into this command.\n")
        token = sys.stdin.read().strip()
        if not re.fullmatch(r"pypi-[A-Za-z0-9_-]+=*", token):
            parser.exit(2, "Expected one complete pypi- token. Check the clipboard.\n")
        env = {**os.environ, "TWINE_PASSWORD": token, "TWINE_NON_INTERACTIVE": "1"}
    return subprocess.run([
        *twine, "upload", "--repository-url", "https://upload.pypi.org/legacy/",
        "--username", "__token__", *(["--verbose"] if args.verbose else []), *files,
    ], env=env).returncode


if __name__ == "__main__":
    raise SystemExit(main())
