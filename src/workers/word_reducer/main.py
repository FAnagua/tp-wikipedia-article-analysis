import os
import logging
import signal
from contextlib import ExitStack

from config import Config
from common import middleware, message_protocol
from common.logging_config import configure_logging
from common.utils.health import Health
from common.utils.q3_state import Q3State


class WordReducer:
    def __init__(self, resources):
        self.config = Config()
        self.health = Health(
            ping_port=int(os.environ["PING_PORT"]),
            host_health=self.config.SELF_KEY,
            name=self.config.SELF_KEY,
        )
        resources.callback(self.health.close)
        self.health.start()
        self.state = Q3State('word_reducer', self.config.ID)
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, f'{self.config.REDUCER_PREFIX}_{self.config.ID}'
        )
        resources.callback(self.input_queue.close)
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, self.config.OUTPUT_QUEUE
        )
        resources.callback(self.output_queue.close)

    def _process_batch(self, message_id, batch):
        client = message_id.split(':', 1)[0]
        state = self.state.get(client)
        if message_id not in state['batches']:
            english = set(state['words']['en'])
            french = set(state['words']['fr'])
            shared = set()
            for word, language in batch:
                if language == 'en':
                    if word in french:
                        shared.add(word)
                    english.add(word)
                elif language == 'fr':
                    if word in english:
                        shared.add(word)
                    french.add(word)
            self.state.record_reducer_batch(
                client, message_id,
                english - state['words']['en'],
                french - state['words']['fr'],
                shared,
            )
        self._finish_ready(client)

    def _process_eof(self, client, source, count):
        source = int(source)
        if not 0 <= source < self.config.MAP_AMOUNT:
            raise ValueError('Invalid Query 3 map source')
        self.state.add_source(client, source, int(count))
        self._finish_ready(client)

    def _finish_ready(self, client):
        state = self.state.get(client)
        if state['closed']:
            return
        ready = self.state.ready(client, self.config.MAP_AMOUNT)
        pending = [word for word, sent in state['outputs'].items() if not sent]
        for start in range(0, len(pending), self.config.BATCH_SIZE):
            words = pending[start:start + self.config.BATCH_SIZE]
            if len(words) < self.config.BATCH_SIZE and not ready:
                break
            self.output_queue.send(message_protocol.internal.serialize_results_query_3([client, words]))
            self.state.mark_batch_sent(client, words)
        if ready and not state.get('eof_sent'):
            self.output_queue.send(message_protocol.internal.serialize_end_q3(client, self.config.ID))
            self.state.mark_eof_sent(client)
        if state['eof_sent']:
            self.state.close_client(client)

    def process_message(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)
        if cmd == message_protocol.internal.constants.InternalCommand.CMD_BATCH:
            self._process_batch(*payload)
        elif cmd == message_protocol.internal.constants.InternalCommand.CMD_EOF:
            self._process_eof(*payload)
        ack()

    def start(self):
        for client in list(self.state.clients):
            self._finish_ready(client)
        logging.info('WordReducer %s started', self.config.ID)
        self.input_queue.start_consuming(self.process_message)

    def handle_sigterm(self, signum, frame):
        self.input_queue.stop_consuming()


def main():
    configure_logging()
    with ExitStack() as resources:
        word_reducer = WordReducer(resources)
        signal.signal(signal.SIGTERM, word_reducer.handle_sigterm)
        word_reducer.start()


if __name__ == "__main__":
    main()
