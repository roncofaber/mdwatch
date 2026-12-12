import sys


def check_python(v: "tuple[int, int]") -> None:
    if v < (3, 12):
        sys.stderr.write(f"mdwatch needs Python 3.12 or newer (found {v[0]}.{v[1]})\n")
        raise SystemExit(2)


check_python(sys.version_info[:2])

from mdwatch.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
