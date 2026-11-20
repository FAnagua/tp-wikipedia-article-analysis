"""Genera el output de las queries de manera serial."""
import argparse
import ast
from collections import Counter
from contextlib import closing
import csv
from datetime import datetime
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
import time

from src.client.parquet_reader import ParquetReader

ROOT = Path(__file__).resolve().parent
WORD_REGEX = r"\b\w+\b"
NUMBER_REGEX = r"[+-]?((\d+\.?\d*)|(\.\d+))"
TOP_SIZE = 20
EMPTY_STOP_WORDS = frozenset()


def load_stopwords():
    from nltk.corpus import stopwords

    try:
        return {
            "en": set(stopwords.words("english")),
            "fr": set(stopwords.words("french")),
        }
    except LookupError:
        raise ValueError(
            "Faltan las stopwords. Descargalas con: python3 -m nltk.downloader stopwords"
        ) from None


def extract_words(abstract, stop_words):
    if not isinstance(abstract, str):
        return []
    return [
        word for word in re.findall(WORD_REGEX, abstract.lower())
        if word not in stop_words and not re.fullmatch(NUMBER_REGEX, word)
    ]


def extract_article_words(article, stop_words_by_language):
    stop_words = stop_words_by_language.get(article["in_language"], EMPTY_STOP_WORDS)
    return extract_words(article["abstract"], stop_words)


def has_biography(sections):
    if not isinstance(sections, str) or not sections:
        return False
    return any(
        section.get("type") == "section"
        and section.get("name", "").lower() in ("biography", "biographie")
        for section in ast.literal_eval(sections)
    )


def article_year(date_modified):
    try:
        return datetime.strptime(date_modified, "%Y-%m-%d %H:%M:%S").year
    except (TypeError, ValueError):
        return None


def generate_results(input_dir, output_dir, max_files, batch_size, stop_words_by_language):
    """Procesa los mismos lotes que el cliente sin cargar todos los artículos."""
    output_dir.mkdir(parents=True, exist_ok=True)
    row_counts = [0] * 5

    with TemporaryDirectory(prefix=".serial_", dir=output_dir) as temp_dir:
        candidates_path = Path(temp_dir) / "q5_candidates.csv"
        counts = Counter()
        english_words, french_words = set(), set()
        previous_total = previous_count = 0

        with (output_dir / "query_1.csv").open("w", newline="", encoding="utf-8") as q1_file, \
             (output_dir / "query_2.csv").open("w", newline="", encoding="utf-8") as q2_file, \
             candidates_path.open("w", newline="", encoding="utf-8") as candidates_file, \
             closing(iter(ParquetReader(input_dir, batch_size, max_files))) as batches:
            q1_writer = csv.writer(q1_file)
            q2_writer = csv.writer(q2_file)
            candidates_writer = csv.writer(candidates_file)
            q1_writer.writerow(["date_modified", "url"])
            q2_writer.writerow(["name", "url", "image"])

            for batch in batches:
                for article in batch:
                    year = article_year(article["date_modified"])
                    words = set(extract_article_words(article, stop_words_by_language))
                    word_count = len(words)
                    counts.update(words)  # Una aparición por artículo.
                    language = article["in_language"]
                    if language == "en":
                        english_words.update(words)
                    elif language == "fr":
                        french_words.update(words)

                    if year is not None and year <= 2020:
                        if language == "en":
                            q1_writer.writerow((article["date_modified"], article["url"]))
                            row_counts[0] += 1
                        if has_biography(article["sections"]):
                            q2_writer.writerow((article["name"], article["url"], article["image"]))
                            row_counts[1] += 1
                        # El notebook no incluye abstracts nulos en el denominador.
                        if article["abstract"] is not None:
                            previous_total += word_count
                            previous_count += 1
                    elif year is not None and year > 2020:
                        candidates_writer.writerow((article["url"], word_count))

        if previous_count == 0:
            raise ValueError(
                "Q5: se necesita al menos un artículo hasta 2020 con abstract no nulo "
                "para calcular el promedio."
            )

        with (output_dir / "query_3.csv").open("w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(["shared_word"])
            shared_words = sorted(english_words & french_words)
            writer.writerows((word,) for word in shared_words)
            row_counts[2] = len(shared_words)

        with (output_dir / "query_4.csv").open("w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(["word", "amount"])
            top_words = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:TOP_SIZE]
            writer.writerows(top_words)
            row_counts[3] = len(top_words)

        average = previous_total / previous_count
        with candidates_path.open(newline="", encoding="utf-8") as candidates_file, \
             (output_dir / "query_5.csv").open("w", newline="", encoding="utf-8") as q5_file:
            writer = csv.writer(q5_file)
            writer.writerow(["url", "word_count"])
            for url, word_count in csv.reader(candidates_file):
                if int(word_count) > average:
                    writer.writerow((url, word_count))
                    row_counts[4] += 1

    return row_counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, default=ROOT / "tests/expected")
    parser.add_argument("--batch-size", type=int, default=1000)
    args = parser.parse_args()
    max_files = None
    if os.environ.get("MAX_INPUT_FILES"):
        try:
            max_files = int(os.environ["MAX_INPUT_FILES"])
        except ValueError:
            parser.error("MAX_INPUT_FILES debe ser un entero mayor que cero")
    if max_files is not None and max_files < 1:
        parser.error("MAX_INPUT_FILES debe ser mayor que cero")

    started_at = time.perf_counter()
    try:
        row_counts = generate_results(
            args.input_dir, args.output_dir, max_files, args.batch_size, load_stopwords()
        )
        for number, count in enumerate(row_counts, 1):
            print(f"{args.output_dir / f'query_{number}.csv'}: {count} resultados")
    finally:
        print(f"Tiempo de ejecución serial: {time.perf_counter() - started_at:.3f} segundos")
    return 0


if __name__ == "__main__":
    sys.exit(main())
