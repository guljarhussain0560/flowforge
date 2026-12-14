"""Module entrypoint for `python -m flowforge`."""

import sys

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
