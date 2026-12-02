import logging
import os


def configure_logging():
    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    level = getattr(logging, level_name, None)
    if not isinstance(level, int):
        raise ValueError(f"Invalid LOG_LEVEL {level_name!r}; use DEBUG, INFO, WARNING, ERROR")
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(message)s")

    # Oculta logs de Pika
    pika_level = logging.DEBUG if level <= logging.DEBUG else logging.WARNING
    logging.getLogger("pika").setLevel(pika_level)
