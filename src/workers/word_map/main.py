import os
import logging
import signal
import zlib
from collections import defaultdict
from contextlib import ExitStack

from config import Config
from common import message_protocol, middleware
from common.logging_config import configure_logging
from common.utils.health import Health
from common.utils.ids import separate_message_id
from common.utils.q3_state import Q3State


def get_key_index(word, total):
    return zlib.crc32(word.encode('utf-8')) % total


class WordMap:
    def __init__(self, resources):
        self.config = Config()
        self.health = Health(
            ping_port=int(os.environ["PING_PORT"]),
            host_health=self.config.SELF_KEY,
            name=self.config.SELF_KEY,
        )
        resources.callback(self.health.close)
        self.health.start()
        self.state = Q3State('word_map', self.config.ID)
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, f'{self.config.INPUT_QUEUE}_{self.config.ID}'
        )
        resources.callback(self.input_queue.close)
        self.outputs = []
        for index in range(self.config.REDUCER_AMOUNT):
            queue = middleware.MessageMiddlewareQueueRabbitMQ(
                self.config.MOM_HOST, f'{self.config.REDUCER_PREFIX}_{index}'
            )
            resources.callback(queue.close)
            self.outputs.append(queue)

    def _process_batch(self, msg_id, batch):
        client = separate_message_id(msg_id)[0]
        state = self.state.get(client)
        if msg_id not in state['batches']:
            partitions = defaultdict(list)
            for item in batch:
                for word in item.get('abstract', '').split():
                    partitions[get_key_index(word, self.config.REDUCER_AMOUNT)].append(
                        [word, item.get('in_language')]
                    )
            outputs = {}
            for reducer, words in partitions.items():
                for index, start in enumerate(range(0, len(words), self.config.BATCH_SIZE)):
                    output_id = f'{msg_id}:map{self.config.ID}:r{reducer}:{index}'
                    outputs[output_id] = {
                        'destination': reducer,
                        'payload': words[start:start + self.config.BATCH_SIZE],
                        'sent': False,
                    }
            self.state.record_map_batch(client, msg_id, outputs)
        self._finish_ready(client)

    def _process_eof(self, client, source, count):
        source = int(source)
        if not 0 <= source < self.config.STOPWORDS_FILTER_AMOUNT:
            raise ValueError('Invalid Query 3 source')
        self.state.add_source(client, source, int(count))
        self._finish_ready(client)

    def _finish_ready(self, client):
        state = self.state.get(client)
        if state['closed']:
            return
        for output_id, output in state['outputs'].items():
            if output['sent'] or output_id.endswith(':eof'):
                continue
            self.outputs[output['destination']].send(
                message_protocol.internal.serialize_batch([output_id, output['payload']])
            )
            self.state.mark_sent(client, output_id)
        if not self.state.ready(client, self.config.STOPWORDS_FILTER_AMOUNT):
            return
        for reducer, queue in enumerate(self.outputs):
            eof_id = f'{client}:map{self.config.ID}:r{reducer}:eof'
            if eof_id not in state['outputs']:
                count = sum(output['destination'] == reducer for key, output in state['outputs'].items()
                            if not key.endswith(':eof'))
                self.state.record_map_eof(client, eof_id, reducer, count)
            eof = state['outputs'][eof_id]
            if not eof['sent']:
                queue.send(message_protocol.internal.serialize_eof([client, self.config.ID, eof['payload']]))
                self.state.mark_sent(client, eof_id)
        self.state.close_client(client)

    def process_data(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)
        if cmd == message_protocol.internal.constants.InternalCommand.CMD_BATCH:
            self._process_batch(*payload)
        elif cmd == message_protocol.internal.constants.InternalCommand.CMD_EOF:
            self._process_eof(*payload)
        ack()

    def start(self):
        for client in list(self.state.clients):
            self._finish_ready(client)
        logging.info('WordMap %s started', self.config.ID)
        self.input_queue.start_consuming(self.process_data)

    def handle_sigterm(self, signum, frame):
        self.input_queue.stop_consuming()


def main() -> int:
    configure_logging()
    with ExitStack() as resources:
        word_map = WordMap(resources)
        signal.signal(signal.SIGTERM, word_map.handle_sigterm)
        word_map.start()
    return 0

if __name__ == "__main__":
    main()
