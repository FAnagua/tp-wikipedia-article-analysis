import logging
import os
import zlib

from common import middleware, message_protocol
from common.logging_config import configure_logging
from common.utils.health import Health
from common.utils.ids import separate_message_id
from common.utils.sum_progress import SumProgress

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
AGGREGATION_AMOUNT = int(os.environ["AGGREGATION_AMOUNT"])
AGGREGATION_PREFIX = os.environ["AGGREGATION_PREFIX"]
STOPWORDS_FILTER_AMOUNT = int(os.environ["STOPWORDS_FILTER_AMOUNT"])
OUTPUT_BATCH_SIZE = 1000


def get_aggregator_index(client_id, total_aggregators):
    return zlib.crc32(client_id.encode("utf-8")) % total_aggregators


class WordsSum:
    def __init__(self):
        self.progress = SumProgress(ID, STOPWORDS_FILTER_AMOUNT)
        self.data_output_exchanges = [
            middleware.MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{index}"]
            )
            for index in range(AGGREGATION_AMOUNT)
        ]
        self.health = Health(ping_port=int(os.environ["PING_PORT"]), host_health=f"sum_{ID}", name=f"sum_{ID}")
        self.health.start()

    def _process_data(self, msg_id, batch):
        client_id, _ = separate_message_id(msg_id)
        counts = {}
        for abstract in batch:
            for word in abstract.get("abstract", "").split():
                counts[word] = counts.get(word, 0) + 1
        self.progress.add_batch(client_id, msg_id, counts)
        self._finish_ready(client_id)

    def _process_eof(self, client_id, source_id, total_batches):
        source_id = int(source_id)
        total_batches = int(total_batches)
        if not 0 <= source_id < STOPWORDS_FILTER_AMOUNT or total_batches < 0:
            raise ValueError("Invalid Q4 EOF")
        self.progress.expect_source(client_id, source_id, total_batches)
        self._finish_ready(client_id)

    def _finish_ready(self, client_id):
        if not self.progress.ready(client_id):
            return

        state = self.progress.clients[client_id]
        destination = get_aggregator_index(client_id, AGGREGATION_AMOUNT)
        aggregator = self.data_output_exchanges[destination]
        words = sorted(state["words"].items())

        for index, start in enumerate(range(0, len(words), OUTPUT_BATCH_SIZE)):
            if index in state["sent"]:
                continue
            batch = words[start:start + OUTPUT_BATCH_SIZE]
            message_id = f"{client_id}:sum{ID}:{index}"
            aggregator.send(message_protocol.internal.serialize_batch([message_id, batch]))
            self.progress.record_sent(client_id, index)

        if not state["eof_sent"]:
            total_batches = (len(words) + OUTPUT_BATCH_SIZE - 1) // OUTPUT_BATCH_SIZE
            aggregator.send(message_protocol.internal.serialize_eof([client_id, ID, total_batches]))
            self.progress.record_eof_sent(client_id)
        self.progress.close_client(client_id)

    def process_data_messsage(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)
        if cmd == message_protocol.constants.InternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif cmd == message_protocol.constants.InternalCommand.CMD_EOF:
            self._process_eof(*payload)
        ack()

    def start(self):
        logging.info("WordsSum %s started", ID)
        input_queue = None
        try:
            input_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
            for client_id in list(self.progress.clients):
                self._finish_ready(client_id)
            input_queue.start_consuming(self.process_data_messsage)
        finally:
            if input_queue is not None:
                input_queue.close()
            for exchange in self.data_output_exchanges:
                exchange.close()
            self.health.close()


def main():
    configure_logging()
    WordsSum().start()
    return 0


if __name__ == "__main__":
    main()
