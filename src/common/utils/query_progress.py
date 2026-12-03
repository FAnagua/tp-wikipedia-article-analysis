import json
import os
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from urllib.parse import quote, unquote

from common.utils.durable_files import compact_closed_journal, sync_directory


@dataclass
class ClientProgress:
    offset: int = 0
    expected: int | None = None
    sources: dict = field(default_factory=dict)
    batches: set = field(default_factory=set)
    outputs: set = field(default_factory=set)
    closed: bool = False

    def contains(self, kind, message):
        if self.closed:
            return True
        if kind == "batch":
            return message in self.batches
        return (kind, message) in self.outputs

    def apply(self, event, value):
        if event == "batch":
            self.batches.add(value)
        elif event == "eof":
            self.expected = value
        elif event == "source":
            source, count = value
            self.sources[source] = count
        elif event == "closed":
            self.closed = True
            self.batches.clear()
            self.outputs.clear()
            self.sources.clear()
        else:
            self.outputs.add((event, value))


class QueryProgress:
    """Append-only journals owned by one worker and its persistent volume."""

    def __init__(self, stage):
        root = Path(os.environ.get("QUERY_STATE_DIR", "/query-state"))
        self.directory = root / stage
        self.pending = self.directory / "pending"
        self.pending.mkdir(parents=True, exist_ok=True)
        sync_directory(root)
        sync_directory(self.directory)
        self._cached = lru_cache(maxsize=32)(lambda client: ClientProgress())

    @contextmanager
    def _journal(self, client):
        path = self.directory / (quote(client, safe="") + ".jsonl")
        journal = path.open("a+b")
        state = self._cached(client)
        journal.seek(state.offset)
        for line in journal:
            if not line.endswith(b"\n"):
                journal.truncate(state.offset)
                journal.flush()
                os.fsync(journal.fileno())
                break
            state.apply(*json.loads(line))
            state.offset += len(line)
        try:
            yield journal, state
        finally:
            journal.close()

    def _append(self, journal, state, event, value):
        line = (json.dumps([event, value]) + "\n").encode()
        journal.write(line)
        journal.flush()
        os.fsync(journal.fileno())
        if state.offset == 0:
            sync_directory(self.directory)
        state.apply(event, value)
        state.offset += len(line)

    def has(self, client, kind, message):
        with self._journal(client) as (_, state):
            return state.contains(kind, message)

    def record(self, client, kind, message):
        with self._journal(client) as (journal, state):
            if not state.contains(kind, message):
                self._append(journal, state, kind, message)

    def expect(self, client, total):
        """Indica que se espera un total de lotes de un cliente, y registra el marcador de espera."""
        with self._journal(client) as (journal, state):
            if state.expected is not None and state.expected != total:
                raise ValueError(f"Conflicting EOF for client {client}")
            if state.closed:
                return
            marker = self.pending / (quote(client, safe="") + ".eof")
            if not marker.exists():
                marker.touch()
                sync_directory(self.pending)
            if state.expected is None:
                self._append(journal, state, "eof", total)

    def expect_source(self, client, source, count):
        """Indica que se espera un total de lotes de un cliente desde una fuente específica, y registra el marcador de espera."""
        with self._journal(client) as (journal, state):
            if state.closed:
                return
            if source in state.sources and state.sources[source] != count:
                raise ValueError(f"Conflicting EOF from {source}")
            marker = self.pending / (quote(client, safe="") + ".eof")
            if not marker.exists():
                marker.touch()
                sync_directory(self.pending)
            if source not in state.sources:
                self._append(journal, state, "source", [source, count])

    def count_for_destination(self, client, destination, destinations):
        """calcula cuántos mensajes de un cliente fueron enviados a un destino específico, dado el total de destinos"""
        with self._journal(client) as (_, state):
            return sum(int(message.rsplit(":", 1)[1]) % destinations == destination
                       for message in state.batches)

    def finish_ready(self, client, publishers, source_count=None):
        """Finaliza los clientes cuyos lotes ya están completos: envía las publicaciones pendientes, registra el cierre y elimina su marcador de espera."""
        if client is None:
            clients = (unquote(marker.stem) for marker in self.pending.glob("*.eof"))
        else:
            clients = (client,)

        for current_client in clients:
            with self._journal(current_client) as (journal, state):
                if not state.closed:
                    if source_count is None:
                        ready = state.expected is not None and state.expected == len(state.batches)
                    else:
                        ready = (len(state.sources) == source_count
                                 and sum(state.sources.values()) == len(state.batches))
                    if not ready:
                        continue
                    # Serialize final sends per client. A publish whose confirmation
                    # was lost can be repeated with the same downstream ID.
                    for kind, publish in publishers:
                        if (kind, "") not in state.outputs:
                            publish(current_client, state.expected if source_count is None else len(state.batches))
                            self._append(journal, state, kind, "")
                    self._append(journal, state, "closed", "")
            if state.closed:
                path = self.directory / (quote(current_client, safe="") + ".jsonl")
                compact_closed_journal(path)
                state.offset = 0
                marker = self.pending / (quote(current_client, safe="") + ".eof")
                if marker.exists():
                    marker.unlink()
                    sync_directory(self.pending)

