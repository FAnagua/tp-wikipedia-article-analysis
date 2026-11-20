"""Lee los Parquet del input en lotes para enviarlos al gateway"""

from datetime import datetime
from pathlib import Path
import re

import pyarrow.parquet as pq


# Son los únicos campos que el gateway envía a las consultas.
INPUT_FIELDS = (
    "abstract",
    "date_modified",
    "image",
    "in_language",
    "name",
    "sections",
    "url",
)


def _file_language(path):
    """Reconoce el idioma en/fr por el nombre del archivo."""
    match = re.match(r"^(en|fr)(?:wiki)?(?:[_-]|$)", path.stem.lower())
    return match.group(1) if match else None


def select_parquet_files(input_dir, max_files=None):
    # Busca recursivamente y alterna los archivos en/fr
    # Se ordenan para que las ejecuciones sean determinísticas y consistentes entre runs
    input_dir = Path(input_dir)
    if not input_dir.is_dir():
        raise NotADirectoryError(f"No existe la carpeta de entrada: {input_dir}")
    if max_files is not None and max_files < 1:
        raise ValueError("MAX_INPUT_FILES debe ser mayor que cero")

    paths = [path for path in input_dir.rglob("*.parquet") if path.is_file()]
    if not paths:
        raise FileNotFoundError(f"No se encontraron archivos .parquet en {input_dir}")

    paths.sort(key=lambda path: (
        path.name,
        len(path.relative_to(input_dir).parts),
        path.relative_to(input_dir).as_posix(),
    ))
    by_language = {"en": [], "fr": [], None: []}
    for path in paths:
        by_language[_file_language(path)].append(path)

    ordered = []
    english = iter(by_language["en"])
    french = iter(by_language["fr"])
    while True:
        en_path = next(english, None)
        fr_path = next(french, None)
        if en_path is None and fr_path is None:
            break
        if en_path is not None:
            ordered.append(en_path)
        if fr_path is not None:
            ordered.append(fr_path)
    ordered.extend(by_language[None])
    return ordered[:max_files]


class ParquetReader:
    def __init__(self, input_dir, batch_size, max_files=None):
        self.input_dir = Path(input_dir)
        if batch_size < 1:
            raise ValueError("BATCH_SIZE debe ser mayor que cero")
        if max_files is not None and max_files < 1:
            raise ValueError("MAX_INPUT_FILES debe ser mayor que cero")
        self.batch_size = batch_size
        self.max_files = max_files

    @staticmethod
    def _normalize_row(row):
        language = row["in_language"]
        image = row["image"]
        modified = row["date_modified"]

        return {
            "abstract": row["abstract"] or None,
            "date_modified": modified.strftime("%Y-%m-%d %H:%M:%S")
            if isinstance(modified, datetime) else modified or None,
            "image": image.get("content_url") if isinstance(image, dict) else None,
            "in_language": language.get("identifier") if isinstance(language, dict) else None,
            "name": row["name"] or None,
            "sections": row["sections"] or None,
            "url": row["url"] or None,
        }

    def __iter__(self):
        for path in select_parquet_files(self.input_dir, self.max_files):
            with pq.ParquetFile(path) as parquet:
                missing = set(INPUT_FIELDS) - set(parquet.schema_arrow.names)
                if missing:
                    raise ValueError(f"Faltan columnas en {path}: {', '.join(sorted(missing))}")
                for record_batch in parquet.iter_batches(batch_size=self.batch_size, columns=INPUT_FIELDS):
                    yield [self._normalize_row(row) for row in record_batch.to_pylist()]
