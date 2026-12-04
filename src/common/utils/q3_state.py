"""Append-only, per-client Query 3 progress journals."""
import os
from pathlib import Path
from urllib.parse import quote, unquote

from common.utils.durable_files import append_jsonl, compact_closed_journal, replay_jsonl


class Q3State:
    def __init__(self, stage, worker_id):
        root = Path(os.environ.get('QUERY_STATE_DIR', '/query-state'))
        self.directory = root / f'{stage}_{worker_id}'
        self.directory.mkdir(parents=True, exist_ok=True)
        self.clients = {}
        for path in self.directory.glob('*.jsonl'):
            client = unquote(path.stem)
            state = self.get(client)
            replay_jsonl(path, lambda event, value: self._apply(state, event, value))
            if state['closed']:
                compact_closed_journal(path)

    def get(self, client):
        return self.clients.setdefault(client, {
            'batches': set(), 'sources': {}, 'outputs': {},
            'words': {'en': set(), 'fr': set()}, 'eof_sent': False, 'closed': False,
        })

    @staticmethod
    def _apply(state, event, value):
        if event == 'map_batch':
            message_id, outputs = value
            state['batches'].add(message_id)
            state['outputs'].update(outputs)
        elif event == 'reducer_batch':
            message_id, english, french, shared = value
            state['batches'].add(message_id)
            state['words']['en'].update(english)
            state['words']['fr'].update(french)
            for word in shared:
                state['outputs'].setdefault(word, False)
        elif event == 'source':
            source, count = value
            state['sources'][str(source)] = count
        elif event == 'map_eof':
            output_id, reducer, count = value
            state['outputs'][output_id] = {
                'destination': reducer, 'payload': count, 'sent': False,
            }
        elif event == 'sent':
            output = state['outputs'][value]
            if isinstance(output, dict):
                # libera memoria
                output.pop('payload', None)
                output['sent'] = True
            else:
                state['outputs'][value] = True
        elif event == 'sent_batch':
            for word in value:
                state['outputs'][word] = True
        elif event == 'eof_sent':
            state['eof_sent'] = True
        elif event == 'closed':
            state['closed'] = True
            state['batches'].clear()
            state['sources'].clear()
            state['outputs'].clear()
            state['words']['en'].clear()
            state['words']['fr'].clear()
        else:
            raise ValueError(f'Unknown Query 3 journal event: {event}')

    def _record(self, client, event, value):
        path = self.directory / (quote(client, safe='') + '.jsonl')
        append_jsonl(path, event, value)
        self._apply(self.get(client), event, value)

    def close_client(self, client):
        if not self.get(client)['closed']:
            self._record(client, 'closed', '')
            compact_closed_journal(self.directory / (quote(client, safe='') + '.jsonl'))

    def record_map_batch(self, client, message_id, outputs):
        if self.get(client)['closed']:
            return
        if message_id not in self.get(client)['batches']:
            self._record(client, 'map_batch', [message_id, outputs])

    def record_reducer_batch(self, client, message_id, english, french, shared):
        if self.get(client)['closed']:
            return
        if message_id not in self.get(client)['batches']:
            self._record(client, 'reducer_batch',
                         [message_id, sorted(english), sorted(french), sorted(shared)])

    def add_source(self, client, source, count):
        state = self.get(client)
        if state['closed']:
            return
        old = state['sources'].get(str(source))
        if old is not None and old != count:
            raise ValueError(f'Conflicting Query 3 EOF for {client} from {source}')
        if count < 0:
            raise ValueError('Negative Query 3 EOF count')
        if old is None:
            self._record(client, 'source', [source, count])

    def record_map_eof(self, client, output_id, reducer, count):
        if output_id not in self.get(client)['outputs']:
            self._record(client, 'map_eof', [output_id, reducer, count])

    def mark_sent(self, client, output_id):
        output = self.get(client)['outputs'][output_id]
        sent = output['sent'] if isinstance(output, dict) else output
        if not sent:
            self._record(client, 'sent', output_id)

    def mark_batch_sent(self, client, words):
        if words:
            self._record(client, 'sent_batch', words)

    def mark_eof_sent(self, client):
        if not self.get(client)['eof_sent']:
            self._record(client, 'eof_sent', '')

    def ready(self, client, source_count):
        state = self.get(client)
        if state['closed']:
            return False
        if len(state['sources']) != source_count:
            return False
        expected = sum(state['sources'].values())
        actual = len(state['batches'])
        if actual > expected:
            raise ValueError(f'Too many Query 3 batches for {client}: {actual} > {expected}')
        return actual == expected
