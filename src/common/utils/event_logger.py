
import os
import threading


class EventLogger:
    """
    Generic append-only event logger.

    Each line has the format:
        EVENT_TYPE|VALUE_1|VALUE_2|...

    Events are loaded into memory when the logger is initialized.
    Duplicate events are ignored.
    """

    SEPARATOR = "|"

    def __init__(self, file_path):
        self.file_path = file_path
        self.lock = threading.Lock()
        self.events = set()

        directory = os.path.dirname(file_path)
        if directory:
            os.makedirs(directory, exist_ok=True)

        self._load_events()

    def _load_events(self):
        if not os.path.exists(self.file_path):
            return

        with open(self.file_path, "r", encoding="utf-8") as file:
            for line in file:
                line = line.rstrip("\n")

                if not line:
                    continue

                event = tuple(line.split(self.SEPARATOR))

                if len(event) >= 2:
                    self.events.add(event)

    def log(self, event_type, *values):
        event = (str(event_type), *map(str, values))

        if any(self.SEPARATOR in value for value in event):
            raise ValueError(
                f"Event values cannot contain '{self.SEPARATOR}'"
            )

        with self.lock:
            if event in self.events:
                return False

            line = self.SEPARATOR.join(event)

            with open(self.file_path, "a", encoding="utf-8") as file:
                file.write(line + "\n")
                file.flush()
                os.fsync(file.fileno())

            self.events.add(event)
            return True

    def has_event(self, event_type, *values):
        event = (str(event_type), *map(str, values))

        with self.lock:
            return event in self.events

    def get_events(self, event_type):
        with self.lock:
            return [
                event[1:]
                for event in self.events
                if event[0] == str(event_type)
            ]
