from datetime import datetime
import os
import logging
import signal
import threading
import zlib

from common.logging_config import configure_logging
from common import middleware, message_protocol
from common.utils import word_item
from common.utils.coordinator import coordinator

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
TOTAL_WORD_SUM_AMOUNT = int(os.environ["TOTAL_WORD_SUM_AMOUNT"])
TOTAL_WORD_SUM_PREFIX = os.environ["TOTAL_WORD_SUM_PREFIX"]
TOTAL_WORD_SUM_CONTROL_EXCHANGE = "TOTAL_WORD_SUM_CONTROL_EXCHANGE"
MY_KEY = f"{TOTAL_WORD_SUM_PREFIX}_{ID}"
ALL_KEYS = [f"{TOTAL_WORD_SUM_PREFIX}_{i}" for i in range(TOTAL_WORD_SUM_AMOUNT)]

AVERAGE_JOIN_AMOUNT = int(os.environ["AVERAGE_JOIN_AMOUNT"])
AVERAGE_JOIN_PREFIX = os.environ["AVERAGE_JOIN_PREFIX"]

OUTPUT_QUEUE_2021 = os.environ["OUTPUT_QUEUE_2021"]

def get_average_join_index(client_id: str, total_average_joins: int):
    key = f"{client_id}".encode("utf-8")
    return zlib.crc32(key) % total_average_joins

class TotalWordSum:
    def __init__(self):
        self.msg_count_by_client: dict[str, int] = {}
        self.lock = threading.Lock()

        self.sum_control_consumer = None
        self.data_output_exchanges = []
        self.expected_batches_by_client = {}

        self.coordinator = coordinator.Coordinator(
            self_key=MY_KEY,
            participant_keys=ALL_KEYS,
            get_local_count=self._get_local_count,
            on_final=self._on_final_eof,
        )

        self.output_queue_2021 = None

    def _process_data(self, client_id, batch):
        word_counts_2020 = []
        word_counts_2021 = []

        for row in batch:
            date_modified = datetime.strptime(
                row.get("date_modified"), "%Y-%m-%d %H:%M:%S"
            )

            word_count = len(row.get("abstract", "").split())

            if date_modified.year <= 2020:
                word_counts_2020.append(word_count)
            else:
                word_counts_2021.append((row.get("url"), word_count))

        join_index = get_average_join_index(
            client_id, AVERAGE_JOIN_AMOUNT
        )

        join_exchange = self.data_output_exchanges[join_index]

        join_exchange.send(
            message_protocol.internal.serialize_batch(
                [client_id, word_counts_2020 if word_counts_2020 else None]
            )
        )

        self.output_queue_2021.send(
            message_protocol.internal.serialize_batch(
                [client_id, word_counts_2021 if word_counts_2021 else None]
            )
        )

        with self.lock:
            self.msg_count_by_client[client_id] = (
                self.msg_count_by_client.get(client_id, 0) + 1
            )

    def _get_local_count(self, client_id):
        with self.lock:
            return self.msg_count_by_client.get(client_id, 0)

    def _listen_control_messages(self):
        self.sum_control_consumer = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, TOTAL_WORD_SUM_CONTROL_EXCHANGE, [MY_KEY], queue_name=f"{MY_KEY}_control"
        )

        sum_control_publisher = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, TOTAL_WORD_SUM_CONTROL_EXCHANGE, ALL_KEYS
        )

        self.data_output_exchanges = [
            middleware.MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST,
                AVERAGE_JOIN_PREFIX,
                [f"{AVERAGE_JOIN_PREFIX}_{i}"],
            )
            for i in range(AVERAGE_JOIN_AMOUNT)
        ]

        self.output_queue_2021 = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE_2021
        )

        def on_control_message(message, ack, nack):
            # logging.debug("Received control message: %r", message)
            self.coordinator.handle_message(
                message, ack, nack, sum_control_publisher
            )

        try:
            self.sum_control_consumer.start_consuming(on_control_message)
        finally:
            try:
                self.sum_control_consumer.close()
            except Exception as e:
                logging.error(
                    "Error occurred while closing sum control consumer: %s", e
                )

            try:
                sum_control_publisher.close()
            except Exception as e:
                logging.error(
                    "Error occurred while closing sum control publisher: %s", e
                )

            for exchange in self.data_output_exchanges:
                try:
                    exchange.close()
                except Exception as e:
                    logging.error(
                        "Error occurred while closing an output exchange: %s", e
                    )

    def _on_final_eof(self, client_id, sender_id):
        if sender_id != MY_KEY:
            return

        with self.lock:
            total_batches = self.expected_batches_by_client.pop(client_id)
            self.msg_count_by_client.pop(client_id, None)
        
        join_index = get_average_join_index(
            client_id, AVERAGE_JOIN_AMOUNT
        )

        self.data_output_exchanges[join_index].send(
            message_protocol.internal.serialize_eof(
                [client_id, total_batches]
            )
        )

        with self.lock:
            self.msg_count_by_client.pop(client_id, None)

    def process_data_messsage(
        self, message, ack, nack, sum_control_publisher
    ):
        cmd, payload = message_protocol.internal.deserialize(message)

        if cmd == message_protocol.constants.ExternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif cmd == message_protocol.constants.ExternalCommand.CMD_EOF:
            client_id, total_batches = payload

            with self.lock:
                self.expected_batches_by_client[client_id] = total_batches

            logging.info(
                "TotalWordSum %s received EOF for client %s (%s batches)",
                ID,
                client_id,
                total_batches,
            )

            self.coordinator.begin(
                client_id,
                total_batches,
                sum_control_publisher,
            )

        ack()

    def start(self):
        logging.info("TotalWordSum %s started", ID)
        control_thread = threading.Thread(
            target=self._listen_control_messages,
            name="total-word-sum-control-consumer",
        )
        control_thread.start()

        input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )

        main_sum_control_publisher = (
            middleware.MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST,
                TOTAL_WORD_SUM_CONTROL_EXCHANGE,
                ALL_KEYS,
            )
        )

        def _signal_handler(signum, frame):
            try:
                input_queue.stop_consuming()
            except Exception as e:
                logging.error(
                    "Error occurred while stopping input queue: %s", e
                )

            if self.sum_control_consumer:
                try:
                    self.sum_control_consumer.stop_consuming_threadsafe()
                except Exception as e:
                    logging.error(
                        "Error occurred while stopping control consumer: %s", e
                    )

        signal.signal(signal.SIGTERM, _signal_handler)
        signal.signal(signal.SIGINT, _signal_handler)

        def on_data_message(message, ack, nack):
            self.process_data_messsage(
                message,
                ack,
                nack,
                main_sum_control_publisher,
            )

        try:
            input_queue.start_consuming(on_data_message)
        finally:
            if control_thread and control_thread.is_alive():
                control_thread.join()

            try:
                input_queue.close()
            except Exception as e:
                logging.error(
                    "Error occurred while closing input queue: %s", e
                )

            try:
                main_sum_control_publisher.close()
            except Exception as e:
                logging.error(
                    "Error occurred while closing main control publisher: %s", e
                )


def main():
    configure_logging()
    total_word_sum = TotalWordSum()
    total_word_sum.start()
    return 0


if __name__ == "__main__":
    main()

