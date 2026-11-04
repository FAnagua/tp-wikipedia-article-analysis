"""Compara cada query esperada con la salida de todos los clientes configurados."""
import csv
from collections import Counter
from pathlib import Path
import sys

import yaml

ROOT = Path(__file__).resolve().parents[1]
EXPECTED_DIR = ROOT / "tests" / "expected"
OUTPUT_DIR = ROOT / "output"
COMPOSE_FILE = ROOT / "docker-compose.yaml"
MAX_DETAILED_DIFFERENCES = 20


def configured_client_ids():
    #Busca en el yaml y devuelve la cantidad de clientes configurados.
    compose = yaml.safe_load(COMPOSE_FILE.read_text(encoding="utf-8"))
    if not isinstance(compose, dict) or not isinstance(compose.get("services"), dict):
        raise ValueError("docker-compose.yaml no tiene un mapa de servicios válido")
    return sorted(
        int(name.removeprefix("client_"))
        for name in compose["services"]
        if isinstance(name, str) and name.startswith("client_") and name[7:].isdigit()
    )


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

    try:
        client_ids = configured_client_ids()
    except (OSError, ValueError, yaml.YAMLError) as error:
        print(f"ERROR: no se pudo leer {COMPOSE_FILE}: {error}")
        return 1
    if not client_ids:
        print(f"ERROR: no se encontraron servicios client_N en {COMPOSE_FILE}")
        return 1

    errors = 0
    for expected_file in expected_files:
        query_number = expected_file.stem.removeprefix("query_")
        try:
            columns = ("name", "url") if query_number == "2" else None
            expected = read_csv(expected_file, columns)
        except (OSError, UnicodeError, csv.Error) as error:
            print(f"ERROR {expected_file.name}: {error}")
            errors += 1
            continue

        for client_id in client_ids:
            label = f"{expected_file.name} client_{client_id}"
            output_file = OUTPUT_DIR / f"output_q{query_number}_{client_id}.csv"
            if not output_file.is_file():
                print(f"ERROR {label}: falta {output_file}")
                errors += 1
                continue

            try:
                actual = read_csv(output_file, columns)
            except (OSError, UnicodeError, csv.Error) as error:
                print(f"ERROR {label}: {error}")
                errors += 1
                continue

            if expected == actual:
                print(f"OK {label}")
            else:
                print(f"ERROR {label}")
                missing = expected - actual
                extra = actual - expected
                missing_count = sum(missing.values())
                extra_count = sum(extra.values())
                if missing_count + extra_count > MAX_DETAILED_DIFFERENCES:
                    unit = "palabra" if query_number in {"3", "4"} else "fila"
                    extra_unit = unit if extra_count == 1 else f"{unit}s"
                    missing_unit = unit if missing_count == 1 else f"{unit}s"
                    print(f"  Sobran {extra_count} {extra_unit} y faltan {missing_count} {missing_unit}")
                else:
                    for row, count in missing.items():
                        print(f"  Falta {count} vez/veces: {row}")
                    for row, count in extra.items():
                        print(f"  Sobra {count} vez/veces: {row}")
                errors += 1

    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
