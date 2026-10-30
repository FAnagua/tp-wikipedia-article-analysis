"""Convierte todos los archivos Parquet de input/ en un único CSV para el cliente."""

import argparse
import csv
from datetime import date, datetime
import os
from pathlib import Path
import tempfile

import pyarrow.parquet as pq


ROOT = Path(__file__).resolve().parent


def csv_value(value, fieldname):
    if value is None:
        return ""
    if fieldname == "date_modified":
        if not isinstance(value, datetime):
            value = datetime.fromisoformat(str(value))
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, (dict, list)):
        # CsvReader usa ast.literal_eval para in_language e image.
        return repr(value)
    return value


def convert(input_dir, output_file, batch_size):
    if not input_dir.is_dir():
        raise NotADirectoryError(f"No existe la carpeta de entrada: {input_dir}")
    paths = sorted(path for path in input_dir.glob("*.parquet") if path.is_file())
    if not paths:
        raise FileNotFoundError(f"No se encontraron archivos .parquet en {input_dir}")
    if batch_size < 1:
        raise ValueError("--batch-size debe ser mayor que cero")

    output_file.parent.mkdir(parents=True, exist_ok=True)
    temp_path = None
    total_rows = 0
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="", dir=output_file.parent,
            prefix=f".{output_file.name}.", suffix=".tmp", delete=False
        ) as file:
            temp_path = Path(file.name)
            fieldnames = None
            writer = None
            for path in paths:
                parquet = pq.ParquetFile(path)
                current_fields = parquet.schema_arrow.names
                if fieldnames is None:
                    fieldnames = current_fields
                    writer = csv.DictWriter(file, fieldnames=fieldnames)
                    writer.writeheader()
                elif current_fields != fieldnames:
                    raise ValueError(f"Las columnas de {path} no coinciden con las del primer Parquet")

                for batch in parquet.iter_batches(batch_size=batch_size):
                    writer.writerows(
                        {key: csv_value(value, key) for key, value in row.items()}
                        for row in batch.to_pylist()
                    )
                    total_rows += batch.num_rows
        os.replace(temp_path, output_file)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
    return len(paths), total_rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=ROOT / "input")
    parser.add_argument("--output", type=Path, default=ROOT / "input/wiki_sample.csv")
    parser.add_argument("--batch-size", type=int, default=512)
    args = parser.parse_args()
    file_count, row_count = convert(args.input_dir, args.output, args.batch_size)
    print(f"{args.output}: {row_count} filas de {file_count} archivos Parquet")


if __name__ == "__main__":
    main()
