import os
import logging
import signal
import threading
import csv

from common.logging_config import configure_logging
from common import middleware, message_protocol
from common.utils.coordinator import coordinator

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
AVERAGE_FILTER_AMOUNT = int(os.environ["AVERAGE_FILTER_AMOUNT"])
AVERAGE_FILTER_PREFIX = os.environ["AVERAGE_FILTER_PREFIX"]
AVERAGE_FILTER_CONTROL_EXCHANGE = "AVERAGE_FILTER_CONTROL_EXCHANGE"
BATCH_SIZE = int(os.environ["BATCH_SIZE"])
MY_KEY = f"{AVERAGE_FILTER_PREFIX}_{ID}"
ALL_KEYS = [f"{AVERAGE_FILTER_PREFIX}_{i}" for i in range(AVERAGE_FILTER_AMOUNT)]

class AverageFilter:
    def __init__(self):
        self.msg_count_by_client: dict[str, int] = {}
        self.lock = threading.Lock()

        self.sum_control_consumer = None
        self.data_output_exchanges = []
        self.expected_batches_by_client = {}
        
        self.average_by_client = {}
        # self.pending_messages_by_client = {}

        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE
        )

        self.coordinator = coordinator.Coordinator(
            self_key=MY_KEY,
            participant_keys=ALL_KEYS,
            get_local_count=self._get_local_count,
            on_final=self._on_final_eof,
        )

        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

        self.pending_dir = os.path.join(base_dir, "pending")
        os.makedirs(self.pending_dir, exist_ok=True)

        self.pending_file = os.path.join(
            self.pending_dir,
            f"{MY_KEY}.csv"
        )

    def _process_data(self, client_id, batch):
        # TotalWordSum puede enviar None como batch, lo cual significa que no hay datos para procesar
        if batch is None:
            batch = []
        logging.debug("Processing data for client %s with batch size %s", client_id, len(batch))
        send_batch = []

        with self.lock:
            if client_id not in self.average_by_client:
                self.save_pending_messages(client_id, batch)
            
            else:
                average = self.average_by_client[client_id]

                for message in batch:
                    url, word_count = message
                    if word_count > average:
                        send_batch.append((url, word_count))
                    if len(send_batch) >= BATCH_SIZE:
                        self.output_queue.send(
                            message_protocol.internal.serialize_results_query_5(
                                [client_id, send_batch]
                            )
                        )
                        send_batch = []

                if len(send_batch) > 0:
                    self.output_queue.send(
                        message_protocol.internal.serialize_results_query_5(
                            [client_id, send_batch]
                        )
                    )
            self.msg_count_by_client[client_id] = self.msg_count_by_client.get(client_id, 0) + 1

    def _get_local_count(self, client_id):
        with self.lock:
            return self.msg_count_by_client.get(client_id, 0)

    def save_pending_messages(self, client_id, batch):
        if not batch:
            return

        file_exists = (
            os.path.exists(self.pending_file)
            and os.path.getsize(self.pending_file) > 0
        )

        with open(self.pending_file, "a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)

            if not file_exists:
                writer.writerow(["client_id", "url", "word_count"])

            for url, word_count in batch:
                writer.writerow([client_id, url, word_count])

    def _listen_control_messages(self):
        self.sum_control_consumer = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, AVERAGE_FILTER_CONTROL_EXCHANGE, [MY_KEY], queue_name=f"{MY_KEY}_control"
        )

        sum_control_publisher = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, AVERAGE_FILTER_CONTROL_EXCHANGE, ALL_KEYS
        )

        def on_control_message(message, ack, nack):
            logging.debug("Received control message: %r", message)
            
            cmd, payload = message_protocol.internal.deserialize(message)

            if cmd == message_protocol.constants.InternalCommand.CMD_AVERAGE:
                client_id, average = payload
                with self.lock:
                    self.average_by_client[client_id] = average

                logging.debug("Average received for client %s: %.2f", client_id, average)

                self.flush_messages(client_id)
                ack()
            else:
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
        # liberar recursos
        if sender_id != MY_KEY:
            return
        
        logging.debug("Final EOF received for client %s from sender %s", client_id, sender_id)

        #LOCK
        self.output_queue.send(
            message_protocol.internal.serialize_end_q5(client_id)
        )

        # with self.lock:
        #     total_batches = self.expected_batches_by_client.pop(client_id)
        #     self.msg_count_by_client.pop(client_id, None)

        # with self.lock:
        #     self.msg_count_by_client.pop(client_id, None)

    def flush_messages(self, client_id):
        with self.lock:
            average = self.average_by_client[client_id]

            if not os.path.exists(self.pending_file):
                return

            temp_file = self.pending_file + ".tmp"
            batch = []

            with open(self.pending_file, "r", newline="", encoding="utf-8") as infile, \
                open(temp_file, "w", newline="", encoding="utf-8") as outfile:

                reader = csv.reader(infile)
                writer = csv.writer(outfile)

                header = next(reader, None)
                if header:
                    writer.writerow(header)

                for row in reader:
                    stored_client_id, url, word_count = row

                    if stored_client_id == client_id:
                        if int(word_count) > average:
                            batch.append((url, int(word_count)))

                        if len(batch) >= BATCH_SIZE:
                            self.output_queue.send(
                                message_protocol.internal.serialize_results_query_5(
                                    [client_id, batch]
                                )
                            )
                            batch = []
                    else:
                        writer.writerow(row)

                if batch:
                    self.output_queue.send(
                        message_protocol.internal.serialize_results_query_5(
                            [client_id, batch]
                        )
                    )

            os.replace(temp_file, self.pending_file)

    def broadcast_average(self, client_id, average, sum_control_publisher: middleware.MessageMiddlewareExchangeRabbitMQ):
        logging.debug("Broadcasting average for client %s: %.2f", client_id, average)

        sum_control_publisher.send_excluded(
            [MY_KEY],
            message_protocol.internal.serialize_average_broadcast(
                [client_id, average]
            )
        )

        self.flush_messages(client_id)

    def process_data_messsage(
        self, message, ack, nack, sum_control_publisher
    ):
        cmd, payload = message_protocol.internal.deserialize(message)

        if cmd == message_protocol.constants.ExternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif cmd == message_protocol.constants.ExternalCommand.CMD_EOF:
            client_id, average, total_batches = payload

            with self.lock:
                self.expected_batches_by_client[client_id] = total_batches
                self.average_by_client[client_id] = average

            logging.info("AverageFilter %s received EOF for client %s (%s batches)", ID, client_id, total_batches)

            self.broadcast_average(client_id, average, sum_control_publisher)

            self.coordinator.begin(
                client_id,
                total_batches,
                sum_control_publisher,
            )

        ack()

    def start(self):
        logging.info("AverageFilter %s started", ID)
        control_thread = threading.Thread(
            target=self._listen_control_messages,
            name="average-filter-control-consumer",
        )
        control_thread.start()

        input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )

        main_sum_control_publisher = (
            middleware.MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST,
                AVERAGE_FILTER_CONTROL_EXCHANGE,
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
                logging.error("Error occurred while closing input queue: %s", e)

            try:
                self.output_queue.close()
            except Exception as e:
                logging.error("Error occurred while closing output queue: %s", e)

            try:
                main_sum_control_publisher.close()
            except Exception as e:
                logging.error(
                    "Error occurred while closing main control publisher: %s", e
                )


def main():
    configure_logging()
    average_filter = AverageFilter()
    average_filter.start()
    return 0


if __name__ == "__main__":
    main()

