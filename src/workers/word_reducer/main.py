import logging
import signal

from config import Config
from common import middleware, message_protocol
from common.logging_config import configure_logging
from common.utils.health import Health
from common.utils.q3_state import Q3State


class WordReducer:
    def __init__(self):
        self.config = Config()
        self.state = Q3State('word_reducer', self.config.ID)
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, f'{self.config.REDUCER_PREFIX}_{self.config.ID}'
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, self.config.OUTPUT_QUEUE
        )
        self.health = Health(
            ping_port=9200,
            host_health=self.config.SELF_KEY,
            name=self.config.SELF_KEY,
        )
        self.health.start()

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
        for word, sent in list(state['outputs'].items()):
            if not sent:
                self.output_queue.send(message_protocol.internal.serialize_results_query_3([client, [word]]))
                self.state.mark_sent(client, word)
        if self.state.ready(client, self.config.MAP_AMOUNT) and not state.get('eof_sent'):
            self.output_queue.send(message_protocol.internal.serialize_end_q3(client, self.config.ID))
            self.state.mark_eof_sent(client)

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

    def close(self):
        try:
            self.input_queue.close()
            self.output_queue.close()
        finally:
            self.health.close()

def main():
    configure_logging()

    word_reducer = WordReducer()
    signal.signal(signal.SIGTERM, word_reducer.handle_sigterm)

    try:
        word_reducer.start()
    finally:
        word_reducer.close()

    return

if __name__ == "__main__":
    main()
