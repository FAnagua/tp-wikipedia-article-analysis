
import csv


class CsvWriter:
    def __init__(self, output_configs: dict[int, dict]):
        self._files = {}
        self._writers = {}

        for query_id, config in output_configs.items():
            output = open(
                config["path"],
                "w",
                newline="",
                encoding="utf-8",
            )
            self._files[query_id] = output

            writer = csv.DictWriter(
                output,
                fieldnames=config["fieldnames"],
            )
            self._writers[query_id] = writer
            writer.writeheader()

    def write(self, query_id: int, rows: list[dict]) -> None:
        self._writers[query_id].writerows(rows)
        self._files[query_id].flush()

    def close(self) -> None:
        for output in self._files.values():
            output.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
