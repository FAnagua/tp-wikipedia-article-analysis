import logging
import zlib
import random
import threading
import signal

from config import Config
from common.logging_config import configure_logging
from common import message_protocol, middleware
from collections import defaultdict
from common.utils.coordinator import coordinator_b

def get_key_index(word: str, total_aggregators: int):
    key = f"{word}".encode("utf-8")
    return zlib.crc32(key) % total_aggregators

class WordMap:
    def __init__(self):
        self.config = Config()
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, self.config.INPUT_QUEUE
        )
        self.data_ouput_exchange = [
            middleware.MessageMiddlewareExchangeRabbitMQ(
                self.config.MOM_HOST,
                self.config.REDUCER_PREFIX,
                [f"{self.config.REDUCER_PREFIX}_{i}"],
            )
            for i in range(self.config.REDUCER_AMOUNT)
        ]
        # batches[client_id][reducer_id] = lista de palabras
        self.batches = defaultdict(
            lambda: defaultdict(list)
        )

        self.total_messages_processed_by_client = {}
        self.total_messages_sent_to_reducers_by_client = {}

        self.lock = threading.Lock()
        self.lock_send_output = threading.Lock()
        
        self.coordinator = coordinator_b.CoordinatorB(
            self_key=self.config.SELF_KEY,
            participant_keys=self.config.ALL_KEYS,
            on_final=self._on_final,
            mom_host=self.config.MOM_HOST,
            name_exchange="word_map_coordinator",
            get_local_count_message_recv=self._get_local_count_message_recv,
            get_local_count_message_send=self._get_local_count_message_send,
            release_resources=self._release_resources,
            mode=coordinator_b.CoordinatorMode.QUERY_NEXT_STAGE
        )


    def _send_batches_to_reducers(self, client_id, reducer_id):

        with self.lock_send_output:
            if self.batches[client_id][reducer_id]:
                self.data_ouput_exchange[reducer_id].send(
                    message_protocol.internal.serialize_batch(
                        [client_id, self.batches[client_id][reducer_id]]
                    )
                )
                self.batches[client_id][reducer_id] = []  # se limpia el batch despues de enviarlo al reducer

                self._sum_total_messages_sent_to_reducers(client_id)

    def _process_batch(self,client_id ,batch):
        #logging.debug(f"Processing batch for client_id: {client_id}, batch size: {len(batch)}")
        for item in batch:
            language = item.get("in_language")

            for word in item.get("abstract", "").split():
                reducer_index = get_key_index(word, self.config.REDUCER_AMOUNT)
                self.batches[client_id][reducer_index].append((word, language)) # {"word": word, "language": language}
                if len(self.batches[client_id][reducer_index]) >= self.config.BATCH_SIZE:
                    self._send_batches_to_reducers(client_id, reducer_index)

        self._sum_total_messages_processed(client_id)

    def _process_eof(self, client_id, total_messages):
        logging.info("WordMap %s received EOF for client %s (%s batches)", self.config.ID, client_id, total_messages)
        self.coordinator.begin(client_id, total_messages)

    def _flush_client(self, client_id: int):
        for reducer_id in range(self.config.REDUCER_AMOUNT):
            self._send_batches_to_reducers(client_id, reducer_id)

        self.batches.pop(client_id, None)

    def process_data(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)

        if cmd == message_protocol.internal.constants.InternalCommand.CMD_BATCH:
            self._process_batch(*payload)
        elif cmd == message_protocol.internal.constants.InternalCommand.CMD_EOF:
            self._process_eof(*payload)

        ack()

    def _sum_total_messages_processed(self, client_id):
        with self.lock:
            self.total_messages_processed_by_client[client_id] = self.total_messages_processed_by_client.get(client_id, 0) + 1
    
    def _sum_total_messages_sent_to_reducers(self, client_id):
        with self.lock:
            self.total_messages_sent_to_reducers_by_client[client_id] = self.total_messages_sent_to_reducers_by_client.get(client_id, 0) + 1

    def _get_local_count_message_recv(self, client_id):
        with self.lock:
            return self.total_messages_processed_by_client.get(client_id, 0)

    def _get_local_count_message_send(self, client_id):
        self._flush_client(client_id)
        with self.lock:
            return self.total_messages_sent_to_reducers_by_client.get(client_id, 0)

    def _release_resources(self, client_id):
        logging.debug("WordMap %s: Releasing resources for client %s.", self.config.ID, client_id)
        self.total_messages_processed_by_client.pop(client_id, None)
        self.total_messages_sent_to_reducers_by_client.pop(client_id, None)

    def _on_final(self, client_id, total_messages_send):
        self._release_resources(client_id)
        logging.debug("WordMap %s: Final coordination for client %s. Total messages sent to reducers: %s", self.config.ID, client_id, total_messages_send)
        index_rand_renducer = random.randint(0, self.config.REDUCER_AMOUNT - 1)
        self.data_ouput_exchange[index_rand_renducer].send(
            message_protocol.internal.serialize_eof([client_id, total_messages_send]) 
        )

    def start(self):
        thread_coordination = threading.Thread(target=self.coordinator.start_consuming)
        thread_coordination.start()
        logging.info("WordMap %s started", self.config.ID)
        self.input_queue.start_consuming(self.process_data)
        thread_coordination.join()

    def handle_sigterm(self, signum, frame):
        logging.debug("Received SIGTERM for WordMap %s. Stopping...", self.config.ID)
        self.input_queue.stop_consuming()
        self.coordinator.stop_consuming_threadsafe()
        # logging.debug(f"WordMap {self.config.ID} stopped.")

    def close(self):
        self.coordinator.close()
        try:
            self.input_queue.close()
        except Exception as e:
            logging.error("Error occurred while closing WordMap %s: %s", self.config.ID, e)

        for exchange in self.data_ouput_exchange:
            try:
                exchange.close()
            except Exception as e:
                logging.error("Error occurred while closing data output exchange for WordMap %s: %s", self.config.ID, e)
        
        logging.debug("WordMap %s closed all resources.", self.config.ID)

def main() -> int:
    configure_logging()

    word_map = WordMap()
    signal.signal(signal.SIGTERM, word_map.handle_sigterm)

    try:
        word_map.start()
    finally:
        word_map.close()
    return 0

if __name__ == "__main__":
    main()
