import json
import os
from collections import Counter
from pathlib import Path
from urllib.parse import quote, unquote


class SumProgress:
    """Durable, per-client progress for a Q4 sum or aggregator worker."""

    def __init__(self, worker_id, source_count, stage="sum"):
        root = Path(os.environ.get("QUERY_STATE_DIR", "/query-state"))
        self.directory = root / f"{stage}_{worker_id}"
        self.directory.mkdir(parents=True, exist_ok=True)
        self.source_count = source_count
        self.clients = {}
        for path in self.directory.glob("*.jsonl"):
            client = unquote(path.stem)
            self.clients[client] = self._load(path)

    @staticmethod
    def _empty():
        return {"batches": set(), "words": Counter(), "sources": {},
                "sent": set(), "eof_sent": False, "closed": False}

    def _load(self, path):
        state = self._empty()
        offset = 0
        with path.open("r+b") as journal:
            for line in journal:
                if not line.endswith(b"\n"):
                    journal.truncate(offset)
                    journal.flush()
                    os.fsync(journal.fileno())
                    break
                self._apply(state, *json.loads(line))
                offset += len(line)
        return state

    @staticmethod
    def _apply(state, event, value):
        if event == "batch":
            message_id, counts = value
            if message_id not in state["batches"]:
                state["batches"].add(message_id)
                state["words"].update(counts)
        elif event == "source":
            source, count = value
            state["sources"][source] = count
        elif event == "sent":
            state["sent"].add(value)
        elif event == "eof_sent":
            state["eof_sent"] = True
        elif event == "closed":
            state["closed"] = True
            state["batches"].clear()
            state["words"].clear()

    def _record(self, client, event, value):
        path = self.directory / (quote(client, safe="") + ".jsonl")
        created = not path.exists()
        with path.open("ab") as journal:
            journal.write((json.dumps([event, value]) + "\n").encode())
            journal.flush()
            os.fsync(journal.fileno())
        if created:
            fd = os.open(self.directory, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        state = self.clients.setdefault(client, self._empty())
        self._apply(state, event, value)

    def add_batch(self, client, message_id, counts):
        state = self.clients.get(client)
        if state and (state["closed"] or message_id in state["batches"]):
            return
        self._record(client, "batch", [message_id, counts])

    def expect_source(self, client, source, count):
        state = self.clients.get(client)
        if state and state["closed"]:
            return
        if state and source in state["sources"]:
            if state["sources"][source] != count:
                raise ValueError(f"Conflicting EOF from stopwords filter {source}")
            return
        self._record(client, "source", [source, count])

    def ready(self, client):
        state = self.clients.get(client)
        return bool(state and not state["closed"]
                    and len(state["sources"]) == self.source_count
                    and len(state["batches"]) == sum(state["sources"].values()))

    def record_sent(self, client, index):
        self._record(client, "sent", index)

    def record_eof_sent(self, client):
        self._record(client, "eof_sent", "")

    def close_client(self, client):
        self._record(client, "closed", "")
