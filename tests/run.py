"""Compara tests/expected/*.csv con los archivos del mismo nombre en output/."""
import csv
from collections import Counter
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
EXPECTED_DIR = ROOT / "tests" / "expected"
OUTPUT_DIR = ROOT / "output"


def read_csv(path):
    with path.open(newline="", encoding="utf-8") as file:
        return Counter(tuple(row) for row in csv.reader(file))


def main():
    expected_files = sorted(EXPECTED_DIR.glob("*.csv"))
    if not expected_files:
        print("No hay casos: agregá los CSV esperados en tests/expected/.")
        return 1

    errors = 0
    for expected_file in expected_files:
        output_file = OUTPUT_DIR / expected_file.name
        if not output_file.is_file():
            print(f"ERROR {expected_file.name}: falta {output_file}")
            errors += 1
            continue

        try:
            expected = read_csv(expected_file)
            actual = read_csv(output_file)
        except (OSError, UnicodeError, csv.Error) as error:
            print(f"ERROR {expected_file.name}: {error}")
            errors += 1
            continue

        if expected == actual:
            print(f"OK {expected_file.name}")
        else:
            print(f"ERROR {expected_file.name}")
            for row, count in (expected - actual).items():
                print(f"  Falta {count} vez/veces: {row}")
            for row, count in (actual - expected).items():
                print(f"  Sobra {count} vez/veces: {row}")
            errors += 1

    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
