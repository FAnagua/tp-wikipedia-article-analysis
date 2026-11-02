"""Genera query_1.csv ... query_5.csv según el enunciado del trabajo práctico."""
import argparse
import ast
from collections import Counter
import csv
from datetime import datetime
from pathlib import Path
import re
import sys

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


def parse_object(value):
    if not value:
        return {}
    return ast.literal_eval(value)


def read_articles(input_file):
    csv.field_size_limit(sys.maxsize)
    with input_file.open(newline="", encoding="utf-8") as file:
        articles = list(csv.DictReader(file))
    for article in articles:
        language = parse_object(article["in_language"])
        image = parse_object(article["image"])
        article["in_language"] = language.get("identifier") if isinstance(language, dict) else None
        article["image"] = image.get("content_url") if isinstance(image, dict) else None
        date = article["date_modified"]
        try:
            article["year"] = datetime.strptime(date, "%Y-%m-%d %H:%M:%S").year if date else None
        except (TypeError, ValueError):
            article["year"] = None
        # El notebook no incluye abstracts nulos en el denominador del promedio.
        article["abstract"] = article["abstract"] or None
    return articles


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


def calculate_queries(articles, stop_words_by_language):
    before = [a for a in articles if a["year"] is not None and a["year"] <= 2020]
    after = [a for a in articles if a["year"] is not None and a["year"] > 2020]

    query_1 = [(a["date_modified"], a["url"]) for a in before if a["in_language"] == "en"]
    query_2 = [
        (a["name"], a["url"], a["image"])
        for a in before if has_biography(a["sections"])
    ]

    counts = Counter()
    english_words, french_words = set(), set()
    for article in articles:
        words = set(extract_article_words(article, stop_words_by_language))
        counts.update(words)  # Una aparición por artículo.
        if article["in_language"] == "en":
            english_words.update(words)
        elif article["in_language"] == "fr":
            french_words.update(words)
    query_3 = [(word,) for word in sorted(english_words & french_words)]
    # El notebook no fija desempate. Usamos orden alfabético para repetir resultados.
    query_4 = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:TOP_SIZE]

    previous_counts = [
        len(set(extract_article_words(a, stop_words_by_language)))
        for a in before if a["abstract"] is not None
    ]
    if not previous_counts:
        raise ValueError(
            "Q5: se necesita al menos un artículo hasta 2020 con abstract no nulo "
            "para calcular el promedio. No se generaron archivos."
        )
    average = sum(previous_counts) / len(previous_counts)
    query_5 = []
    for article in after:
        count = len(set(extract_article_words(article, stop_words_by_language)))
        if count > average:
            query_5.append((article["url"], count))

    return [
        (["date_modified", "url"], query_1),
        (["name", "url", "image"], query_2),
        (["shared_word"], query_3),
        (["word", "amount"], query_4),
        (["url", "abstract_word_count"], query_5),
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, nargs="?", default=ROOT / "input/wiki_sample.csv")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "tests/expected")
    args = parser.parse_args()
    articles = read_articles(args.input)
    results = calculate_queries(articles, load_stopwords())
    args.output_dir.mkdir(parents=True, exist_ok=True)
    for number, (header, rows) in enumerate(results, 1):
        path = args.output_dir / f"query_{number}.csv"
        with path.open("w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(header)
            writer.writerows(rows)
        print(f"{path}: {len(rows)} resultados")
    return 0


if __name__ == "__main__":
    sys.exit(main())
