import os
import logging
import signal

from common.logging_config import configure_logging
from common import middleware, message_protocol

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
AVERAGE_JOIN_AMOUNT = int(os.environ["AVERAGE_JOIN_AMOUNT"])
AVERAGE_JOIN_PREFIX = os.environ["AVERAGE_JOIN_PREFIX"]

class AverageJoin:

    def __init__(self):
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, AVERAGE_JOIN_PREFIX, [f"{AVERAGE_JOIN_PREFIX}_{ID}"], queue_name=f"{AVERAGE_JOIN_PREFIX}_{ID}"
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE
        )

        self.total_words_by_client: dict[str, int] = {}
        self.total_abstracts_by_client: dict[str, int] = {}
        self.received_batches_by_client: dict[str, int] = {}
        self.expected_batches_by_client: dict[str, int] = {}

        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)

    def _signal_handler(self, signum, frame):
        try:
            self.input_exchange.stop_consuming()
        except Exception as e:
            logging.error("Error occurred while stopping consumption: %s", e)

    def _process_data(self, client_id, words_batch):
        self.received_batches_by_client[client_id] = (
            self.received_batches_by_client.get(client_id, 0) + 1
        )

        if words_batch is not None:
            self.total_words_by_client[client_id] = (
                self.total_words_by_client.get(client_id, 0) + sum(words_batch)
            )

            self.total_abstracts_by_client[client_id] = (
                self.total_abstracts_by_client.get(client_id, 0) + len(words_batch)
            )

        self._try_finalize_client(client_id)


    def _process_eof(self, client_id, total_batches):
        logging.info("AverageJoin %s received EOF for client %s (%s batches)", ID, client_id, total_batches)

        self.expected_batches_by_client[client_id] = total_batches

        self._try_finalize_client(client_id)


    def _try_finalize_client(self, client_id):
        expected = self.expected_batches_by_client.get(client_id)

        if expected is None:
            return

        received = self.received_batches_by_client.get(client_id, 0)

        if received < expected:
            return

        if received > expected:
            logging.warning(
                "Client %s: received more batches than expected (%s/%s)",
                client_id,
                received,
                expected,
            )
            return

        total_words = self.total_words_by_client.pop(client_id, 0)
        total_abstracts = self.total_abstracts_by_client.pop(client_id, 0)

        average = (
            total_words / total_abstracts
            if total_abstracts > 0
            else 0
        )

        logging.info("Client %s - Average words per abstract (<= 2020): %.2f", client_id, average)

        self.output_queue.send(
            message_protocol.internal.serialize_eof(
                [client_id, average, expected]
            )
        )

        self.received_batches_by_client.pop(client_id, None)
        self.expected_batches_by_client.pop(client_id, None)


    def process_data_messsage(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)
        logging.debug("Received message for processing: %s", message)

        if cmd == message_protocol.constants.ExternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif cmd == message_protocol.constants.ExternalCommand.CMD_EOF:
            self._process_eof(*payload)

        ack()

    def start(self):
        logging.info("AverageJoin %s started", ID)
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
    average_join = AverageJoin()
    average_join.start()
    return 0


if __name__ == "__main__":
    main()
