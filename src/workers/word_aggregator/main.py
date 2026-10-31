import os
import logging
import bisect
import signal

from common import middleware, message_protocol
from common.utils import word_item

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
SUM_AMOUNT = int(os.environ["SUM_AMOUNT"])
AGGREGATION_AMOUNT = int(os.environ["AGGREGATION_AMOUNT"])
AGGREGATION_PREFIX = os.environ["AGGREGATION_PREFIX"]
TOP_SIZE = int(os.environ["TOP_SIZE"])


class WordsAggregator:

    def __init__(self):
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{ID}"]
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE
        )

        self.word_top_by_client: dict[str, list[word_item.WordItem]] = {}
        self.eofs_count_by_client: dict[str, int] = {}

        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)

    def _signal_handler(self, signum, frame):
        try:
            self.input_exchange.stop_consuming()
        except Exception as e:
            logging.error(f"Error occurred while stopping consumption: {e}")

    def _process_data(self, client_id, words_batch):
        logging.info("Processing data message")
        if client_id not in self.word_top_by_client:
            self.word_top_by_client[client_id] = []

        client_top = self.word_top_by_client[client_id]

        for word, amount in words_batch:
            self._insert_word_item(client_top, word, amount)

    def _insert_word_item(self, client_top, word, amount):
        for i in range(len(client_top)):
            if client_top[i].word == word:
                client_top[i] = client_top[i] + word_item.WordItem(word, amount)
                client_top.sort()
                return
        bisect.insort(client_top, word_item.WordItem(word, amount))

    def _process_eof(self, client_id):
        logging.info(f"Received EOF for client {client_id}")
        self.eofs_count_by_client[client_id] = (
            self.eofs_count_by_client.get(client_id, 0) + 1
        )

        if self.eofs_count_by_client[client_id] != SUM_AMOUNT:
            return

        self.eofs_count_by_client.pop(client_id, None)
        client_top = self.word_top_by_client.pop(client_id, [])

        word_chunk = list(client_top[-TOP_SIZE:])
        word_chunk.reverse()
        word_top = list(
            map(
                lambda word_item: (word_item.word, word_item.amount),
                word_chunk,
            )
        )

        message = [client_id, word_top]
        logging.info(f"Top {TOP_SIZE} words for client {client_id}: {word_top}")
        
        self.output_queue.send(
            message_protocol.internal.serialize_results_query_4(message)
        )
        
        self.output_queue.send(
            message_protocol.internal.serialize_end_q4(client_id)
        )

    def process_data_messsage(self, message, ack, nack):
        # logging.info(f"Received message for processing, {message}")
        cmd, payload = message_protocol.internal.deserialize(message)

        if cmd == message_protocol.constants.ExternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif cmd == message_protocol.constants.ExternalCommand.CMD_EOF:
            self._process_eof(*payload)

        ack()

    def start(self):
        try:
            self.input_exchange.start_consuming(self.process_data_messsage)
        finally:
            try:
                self.input_exchange.close()
            except Exception as e:
                logging.error(f"Error occurred while closing input exchange: {e}")

            try:
                self.output_queue.close()
            except Exception as e:
                logging.error(f"Error occurred while closing output queue: {e}")


def main():
    logging.basicConfig(level=logging.INFO)
    words_aggregator = WordsAggregator()
    words_aggregator.start()
    return 0


if __name__ == "__main__":
    main()