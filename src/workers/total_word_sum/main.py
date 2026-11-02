from datetime import datetime
import os
import logging
import signal
import threading
import zlib

from common import middleware, message_protocol
from common.utils import word_item
from common.utils.coordinator import coordinator

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
TOTAL_WORD_SUM_AMOUNT = int(os.environ["TOTAL_WORD_SUM_AMOUNT"])
TOTAL_WORD_SUM_PREFIX = os.environ["TOTAL_WORD_SUM_PREFIX"]
TOTAL_WORD_SUM_CONTROL_EXCHANGE = "TOTAL_WORD_SUM_CONTROL_EXCHANGE"
AVERAGE_JOIN_AMOUNT = int(os.environ["AVERAGE_JOIN_AMOUNT"])
AVERAGE_JOIN_PREFIX = os.environ["AVERAGE_JOIN_PREFIX"]
MY_KEY = f"{TOTAL_WORD_SUM_PREFIX}_{ID}"
ALL_KEYS = [f"{TOTAL_WORD_SUM_PREFIX}_{i}" for i in range(TOTAL_WORD_SUM_AMOUNT)]


def get_average_join_index(client_id: str, total_average_joins: int):
    key = f"{client_id}".encode("utf-8")
    return zlib.crc32(key) % total_average_joins

class TotalWordSum:
    def __init__(self):
        # self.words_dict_by_client: dict[str, dict[str, word_item.WordItem]] = {}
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

    # def _process_data(self, client_id, batch):
    #     with self.lock:
    #         if client_id not in self.words_dict_by_client:
    #             self.words_dict_by_client[client_id] = {}
    #             self.msg_count_by_client[client_id] = 0

    #         client_dict = self.words_dict_by_client[client_id]

    #         for abstract in batch: 
    #             for word in abstract.get('abstract', '').split():
    #                 client_dict[word] = client_dict.get(
    #                     word, word_item.WordItem(word, 0)
    #                 ) + word_item.WordItem(word, 1)

    #         self.msg_count_by_client[client_id] += 1

    # REVISION def _process_data(self, client_id, batch):
    #     words = {}

    #     for abstract in batch:
    #         for word in abstract.get("abstract", "").split():
    #             words[word] = words.get(word, 0) + 1

    #     results = [
    #         [word, amount]
    #         for word, amount in words.items()
    #     ]

    #     join_index = get_average_join_index(client_id, AVERAGE_JOIN_AMOUNT)
    #     join_exchange = self.data_output_exchanges[join_index]

    #     join_exchange.send(
    #         message_protocol.internal.serialize_batch(
    #             [client_id, results]
    #         )
    #     )

    #     with self.lock:
    #         self.msg_count_by_client[client_id] = (
    #             self.msg_count_by_client.get(client_id, 0) + 1
    #         )

    def _process_data(self, client_id, batch):
        words_2020 = {}
        words_2021 = {}

        for row in batch:
            date_modified = datetime.strptime(
                row.get("date_modified"), "%Y-%m-%d %H:%M:%S"
            )

            year = date_modified.year

            if year <= 2020:
                target = words_2020
            elif year >= 2021:
                target = words_2021

            for word in row.get("abstract", "").split():
                target[word] = target.get(word, 0) + 1

        results_2020 = [
            [word, amount]
            for word, amount in words_2020.items()
        ]

        results_2021 = [
            [word, amount]
            for word, amount in words_2021.items()
        ]

        join_index = get_average_join_index(
            client_id, AVERAGE_JOIN_AMOUNT
        )

        join_exchange = self.data_output_exchanges[join_index]

        join_exchange.send(
            message_protocol.internal.serialize_batch(
                [client_id, results_2020]
            )
        )

        join_exchange.send(
            message_protocol.internal.serialize_batch(
                [client_id, results_2021]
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
            MOM_HOST, TOTAL_WORD_SUM_CONTROL_EXCHANGE, [MY_KEY]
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

        def on_control_message(message, ack, nack):
            logging.info("Received control message: %r", message)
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
                    f"Error occurred while closing sum control consumer: {e}"
                )

            try:
                sum_control_publisher.close()
            except Exception as e:
                logging.error(
                    f"Error occurred while closing sum control publisher: {e}"
                )

            for exchange in self.data_output_exchanges:
                try:
                    exchange.close()
                except Exception as e:
                    logging.error(
                        f"Error occurred while closing an output exchange: {e}"
                    )

    # def _on_final_eof(self, client_id):
    #     self._send_results_to_aggregator(
    #         client_id, self.data_output_exchanges
    #     )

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

    # def _send_results_to_aggregator(
    #     self, client_id, data_output_exchanges
    # ):
    #     with self.lock:
    #         client_dict = self.words_dict_by_client.pop(client_id, {})
    #         self.msg_count_by_client.pop(client_id, None)

    #     agg_index = get_average_join_index(client_id, AVERAGE_JOIN_AMOUNT)
    #     aggregator = data_output_exchanges[agg_index]
    #     logging.info(
    #         f"Sending accumulated totals for client {client_id} to Aggregator {agg_index}"
    #     )

    #     batch = []
    #     batch_size = 1000

    #     for final_word_item in client_dict.values():
    #         batch.append([
    #             final_word_item.word,
    #             final_word_item.amount,
    #         ])

    #         if len(batch) == batch_size:
    #             aggregator.send(
    #                 message_protocol.internal.serialize_batch([client_id, batch])
    #             )

    #             logging.info(
    #                 "Sent batch of %s words to Aggregator %s for client %s",
    #                 len(batch),
    #                 agg_index,
    #                 client_id,
    #             )

    #             batch = []

    #     if batch:
    #         aggregator.send(
    #             message_protocol.internal.serialize_batch([client_id, batch])
    #         )

    #     logging.info("Broadcasting EOF message")

    #     for data_output_exchange in data_output_exchanges:
    #         data_output_exchange.send(
    #             message_protocol.internal.serialize_eof([client_id])
    #         )

    def process_data_messsage(
        self, message, ack, nack, sum_control_publisher
    ):
        logging.info(f"Received message for processing, {message}")
        cmd, payload = message_protocol.internal.deserialize(message)

        if cmd == message_protocol.constants.ExternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif cmd == message_protocol.constants.ExternalCommand.CMD_EOF:
            client_id, total_batches = payload

            with self.lock:
                self.expected_batches_by_client[client_id] = total_batches

            logging.info(
                "EOF received for %s. Expected total: %s",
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
        logging.info("Starting TotalWordSum worker...")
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
                    f"Error occurred while stopping input queue: {e}"
                )

            if self.sum_control_consumer:
                try:
                    self.sum_control_consumer.connection.add_callback_threadsafe(
                        self.sum_control_consumer.stop_consuming
                    )
                except Exception as e:
                    logging.error(
                        f"Error occurred while stopping control consumer: {e}"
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
                    f"Error occurred while closing input queue: {e}"
                )

            try:
                main_sum_control_publisher.close()
            except Exception as e:
                logging.error(
                    f"Error occurred while closing main control publisher: {e}"
                )


def main():
    logging.basicConfig(level=logging.INFO)
    total_word_sum = TotalWordSum()
    total_word_sum.start()
    return 0


if __name__ == "__main__":
    main()

