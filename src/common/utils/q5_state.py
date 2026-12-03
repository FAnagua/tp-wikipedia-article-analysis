"""Durable per-client event logs for the three Query 5 stages."""
import os
from pathlib import Path
from urllib.parse import quote, unquote
from common.utils.durable_files import append_jsonl, compact_closed_journal, replay_jsonl, sync_directory


class Q5State:
    def __init__(self, stage, worker_id):
        self.directory = Path(os.environ.get('QUERY_STATE_DIR', '/query-state')) / f'{stage}_{worker_id}'
        self.directory.mkdir(parents=True, exist_ok=True)
        sync_directory(self.directory.parent)
        self.clients = {}
        for path in self.directory.glob('*.jsonl'):
            client = unquote(path.stem)
            replay_jsonl(path, lambda event, value: self._apply(client, event, value))
            if self.get(client)['closed']:
                compact_closed_journal(path)

    def get(self, client):
        return self.clients.setdefault(client, {'batches': {}, 'sources': {}, 'sent': set(), 'average': None, 'closed': False})

    def _apply(self, client, event, value):
        state = self.get(client)
        if event == 'batch':
            message_id, data = value
            state['batches'].setdefault(message_id, data)
        elif event == 'source':
            source, data = value
            state['sources'].setdefault(str(source), data)
        elif event == 'sent':
            state['sent'].add(value)
        elif event == 'average':
            state['average'] = value
        elif event == 'closed':
            state['closed'] = True
        else:
            raise ValueError(f'Unknown Q5 event {event}')

    def record(self, client, event, value):
        state = self.get(client)
        if state['closed']:
            return
        if event == 'batch' and value[0] in state['batches']:
            if state['batches'][value[0]] != value[1]:
                raise ValueError('Conflicting Q5 batch')
            return
        if event == 'source' and str(value[0]) in state['sources']:
            if state['sources'][str(value[0])] != value[1]:
                raise ValueError('Conflicting Q5 EOF')
            return
        if event == 'sent' and value in state['sent']:
            return
        if event == 'average' and state['average'] is not None:
            if state['average'] != value:
                raise ValueError('Conflicting Q5 average')
            return
        append_jsonl(self.directory / (quote(client, safe='') + '.jsonl'), event, value)
        self._apply(client, event, value)
        if event == 'closed':
            compact_closed_journal(self.directory / (quote(client, safe='') + '.jsonl'))
