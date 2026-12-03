import os
import logging
import bisect
import signal
import heapq

from common.logging_config import configure_logging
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
            MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{ID}"], queue_name=f"{AGGREGATION_PREFIX}_{ID}"
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE
        )

        self.eofs_count_by_client: dict[str, int] = {}
        self.word_counts_by_client: dict[str, dict[str, int]] = {}

        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)

    def _signal_handler(self, signum, frame):
        try:
            self.input_exchange.stop_consuming()
        except Exception as e:
            logging.error("Error occurred while stopping consumption: %s", e)

    def _process_data(self, client_id, words_batch):    
        logging.debug("Processing data message")

        if client_id not in self.word_counts_by_client:
            self.word_counts_by_client[client_id] = {}

        client_counts = self.word_counts_by_client[client_id]

        for word, amount in words_batch:
            client_counts[word] = client_counts.get(word, 0) + amount

    def _insert_word_item(self, client_top, word, amount):
        for i in range(len(client_top)):
            if client_top[i].word == word:
                client_top[i] = client_top[i] + word_item.WordItem(word, amount)
                client_top.sort()
                return
        bisect.insort(client_top, word_item.WordItem(word, amount))

    def _process_eof(self, client_id):
        self.eofs_count_by_client[client_id] = (
            self.eofs_count_by_client.get(client_id, 0) + 1
        )

        logging.debug(
            "WordAggregator %s received EOF %s/%s for client %s",
            ID,
            self.eofs_count_by_client[client_id],
            SUM_AMOUNT,
            client_id,
        )

        if self.eofs_count_by_client[client_id] != SUM_AMOUNT:
            return

        self.eofs_count_by_client.pop(client_id, None)

        client_counts = self.word_counts_by_client.pop(client_id, {})

        word_top = heapq.nlargest(
            TOP_SIZE,
            client_counts.items(),
            key=lambda item: item[1]
        )

        message = [client_id, word_top]

        logging.debug(
            "Top %s words for client %s: %s", TOP_SIZE, client_id, word_top
        )

        self.output_queue.send(
            message_protocol.internal.serialize_results_query_4(message)
        )

        self.output_queue.send(
            message_protocol.internal.serialize_end_q4(client_id)
        )
        logging.info("WordAggregator %s received all %s EOFs and finished client %s", ID, SUM_AMOUNT, client_id)

    def process_data_messsage(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)

        if cmd == message_protocol.constants.ExternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif cmd == message_protocol.constants.ExternalCommand.CMD_EOF:
            self._process_eof(*payload)

        ack()

    def start(self):
        logging.info("WordAggregator %s started", ID)
        try:
            self.input_exchange.start_consuming(self.process_data_messsage)
        finally:
            try:
                self.input_exchange.close()
            except Exception as e:
                logging.error("Error occurred while closing input exchange: %s", e)

            try:
                self.output_queue.close()
            except Exception as e:
                logging.error("Error occurred while closing output queue: %s", e)


def main():
    configure_logging()
    words_aggregator = WordsAggregator()
    words_aggregator.start()
    return 0


if __name__ == "__main__":
    main()
