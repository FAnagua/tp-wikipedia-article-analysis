import logging
import threading
import signal

from config import Config
from common.logging_config import configure_logging
from common import middleware, message_protocol
from collections import defaultdict

from common.utils.coordinator import coordinator_b
class WordReducer:
    def __init__(self):
        self.config = Config()
        self.input_exchenge = middleware.MessageMiddlewareExchangeRabbitMQ(
            self.config.MOM_HOST, 
            self.config.REDUCER_PREFIX, 
            [f"{self.config.REDUCER_PREFIX}_{self.config.ID}"],
            queue_name=f"{self.config.REDUCER_PREFIX}_{self.config.ID}"
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, self.config.OUTPUT_QUEUE
        )
        self.english_words = defaultdict(set)
        self.french_words = defaultdict(set)
        self.sent_words = defaultdict(set)

        self.total_messages_processed_by_client = {}
        self.counter_lock = threading.Lock()

        self.coordinator = coordinator_b.CoordinatorB(
            self_key=self.config.SELF_KEY,
            participant_keys=self.config.ALL_KEYS,
            on_final=self._on_final,
            mom_host=self.config.MOM_HOST,
            name_exchange="word_reducer_coordinator",
            get_local_count_message_recv=self._get_local_count_message_recv,
            get_local_count_message_send=None,
            release_resources=self._release_resources,
            mode=coordinator_b.CoordinatorMode.FINAL_EOF
        )

    def _process_batch(self, client_id, batch):
        #logging.debug(f"Processing batch for client_id: {client_id}, batch size: {len(batch)}")
        shared_words = set()

        for word, language in batch:

            if language == "en":

                if word in self.french_words[client_id]: # Buscar en un set en promedio es O(1)
                    if word not in self.sent_words[client_id]:
                        shared_words.add(word)

                self.english_words[client_id].add(word)

            elif language == "fr":

                if word in self.english_words[client_id]:
                    if word not in self.sent_words[client_id]:
                        shared_words.add(word)

                self.french_words[client_id].add(word)

        if shared_words:

            words = list(shared_words)

            self.output_queue.send(
                message_protocol.internal.serialize_results_query_3([client_id, words])
            )

            self.sent_words[client_id].update(shared_words)

        self._sum_total_messages_processed(client_id)

    def _process_eof(self, client_id, total_messages):
        logging.info("WordReducer %s received EOF for client %s (%s batches)", self.config.ID, client_id, total_messages)
        self.coordinator.begin(client_id, total_messages)

    def process_message(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)

        if cmd == message_protocol.internal.constants.InternalCommand.CMD_BATCH:
            self._process_batch(*payload)
        elif cmd == message_protocol.internal.constants.InternalCommand.CMD_EOF:
            self._process_eof(*payload)

        ack()  

    def _sum_total_messages_processed(self, client_id):
        with self.counter_lock:
            self.total_messages_processed_by_client[client_id] = self.total_messages_processed_by_client.get(client_id, 0) + 1

    def _get_local_count_message_recv(self, client_id):
        with self.counter_lock:
            return self.total_messages_processed_by_client.get(client_id, 0)

    def _release_resources(self, client_id):
        logging.debug("WordReducer %s: Releasing resources for client %s.", self.config.ID, client_id)
        self.total_messages_processed_by_client.pop(client_id, None)
        self.english_words.pop(client_id, None)
        self.french_words.pop(client_id, None)
        self.sent_words.pop(client_id, None)

    def _on_final(self, client_id):
        self._release_resources(client_id)
        self.output_queue.send(
            message_protocol.internal.serialize_end_q3(client_id)
        )
        logging.debug("WordReducer %s: Final coordination for client %s.", self.config.ID, client_id)

    def start(self):
        logging.info("WordReducer %s started", self.config.ID)
        thread_coordination = threading.Thread(target=self.coordinator.start_consuming)
        thread_coordination.start()
        self.input_exchenge.start_consuming(self.process_message)
        thread_coordination.join()

    def handle_sigterm(self, signum, frame):
        logging.debug("WordReducer %s: Received SIGTERM. Initiating graceful shutdown.", self.config.ID)
        self.input_exchenge.stop_consuming()
        self.coordinator.stop_consuming_threadsafe()

    def close(self):
        self.coordinator.close()
        try:
            self.input_exchenge.close()
        except Exception as e:
            logging.error("Error occurred while closing input exchange: %s", e)
        
        try:
            self.output_queue.close()
        except Exception as e:
            logging.error("Error occurred while closing output queue: %s", e)
        
        logging.debug("WordReducer %s: Closed all resources.", self.config.ID)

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
