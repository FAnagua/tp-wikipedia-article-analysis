import logging
import os


class InfoOnlyFilter(logging.Filter):
    def filter(self, record):
        return record.levelno == logging.INFO


def configure_logging():
    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    level = getattr(logging, level_name, None)
    if not isinstance(level, int):
        raise ValueError(f"Invalid LOG_LEVEL {level_name!r}; use DEBUG, INFO, WARNING, ERROR")
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(message)s")
    root_logger = logging.getLogger()
    root_logger.setLevel(level)
    for handler in root_logger.handlers:
        for item in handler.filters:
            if isinstance(item, InfoOnlyFilter):
                handler.removeFilter(item)
        if level == logging.INFO:
            handler.addFilter(InfoOnlyFilter())

    # Oculta logs de Pika
    pika_level = logging.DEBUG if level <= logging.DEBUG else logging.WARNING
    logging.getLogger("pika").setLevel(pika_level)
