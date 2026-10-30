"""Compara tests/expected/query_N.csv con output/output_qN_0.csv."""
import csv
from collections import Counter
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
EXPECTED_DIR = ROOT / "tests" / "expected"
OUTPUT_DIR = ROOT / "output"


def read_csv(path, columns=None):
    with path.open(newline="", encoding="utf-8") as file:
        if columns is not None:
            reader = csv.DictReader(file)
            if reader.fieldnames is None or any(column not in reader.fieldnames for column in columns):
                raise csv.Error(f"{path}: faltan columnas requeridas: {', '.join(columns)}")
            rows = Counter()
            for row in reader:
                if None in row or any(row[column] is None for column in columns):
                    raise csv.Error(f"{path}: fila CSV incompleta")
                rows[tuple(row[column] for column in columns)] += 1
            return rows
        return Counter(tuple(row) for row in csv.reader(file))


def main():
    expected_files = sorted(EXPECTED_DIR.glob("*.csv"))
    if not expected_files:
        print("No hay casos: agregá los CSV esperados en tests/expected/.")
        return 1

    errors = 0
    for expected_file in expected_files:
        query_number = expected_file.stem.removeprefix("query_")
        output_file = OUTPUT_DIR / f"output_q{query_number}_0.csv"
        if not output_file.is_file():
            print(f"ERROR {expected_file.name}: falta {output_file}")
            errors += 1
            continue

        try:
            columns = ("name", "url") if query_number == "2" else None
            expected = read_csv(expected_file, columns)
            actual = read_csv(output_file, columns)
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
