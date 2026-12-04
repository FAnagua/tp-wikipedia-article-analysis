import logging
import os, re, nltk
import signal

from common.logging_config import configure_logging
from common import middleware, message_protocol
from common.utils.filter_common import filter_fields
from common.utils.ids import separate_message_id
from common.utils.query_progress import QueryProgress
from common.utils.health import Health


from nltk.corpus import stopwords

MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = f'{os.environ["INPUT_QUEUE"]}_{os.environ["ID"]}'
OUTPUT_QUEUE_QUERY_3 = os.environ["OUTPUT_QUEUE_QUERY_3"]
OUTPUT_QUEUE_QUERY_4 = os.environ["OUTPUT_QUEUE_QUERY_4"]
OUTPUT_QUEUE_QUERY_5 = os.environ["OUTPUT_QUEUE_QUERY_5"]
WORD_MAP_AMOUNT = int(os.environ["WORD_MAP_AMOUNT"])
REPEATED_WORD_SUM_AMOUNT = int(os.environ["SUM_AMOUNT"])
TOTAL_WORD_SUM_AMOUNT = int(os.environ["TOTAL_WORD_SUM_AMOUNT"])
WORKER_ID = int(os.environ["ID"])

nltk.download('stopwords', quiet=True)
stop_words_en = set(stopwords.words('english'))
stop_words_fr = set(stopwords.words('french'))
WORD_REGEX = r"\b\w+\b"
NUMBER_REGEX = r"[+-]?((\d+\.?\d*)|(\.\d+))"


class StopWordsFilter:
    def __init__(self):
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )

        self.output_queue_q3 = [middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, f"{OUTPUT_QUEUE_QUERY_3}_{index}"
        ) for index in range(WORD_MAP_AMOUNT)]
        self.output_queue_q4 = [middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, f"{OUTPUT_QUEUE_QUERY_4}_{index}"
            )
            for index in range(REPEATED_WORD_SUM_AMOUNT)
        ]
        self.output_queue_q5 = [middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, f"{OUTPUT_QUEUE_QUERY_5}_{index}"
        ) for index in range(TOTAL_WORD_SUM_AMOUNT)]
        self.progress = QueryProgress("stopwords_filter")
        self.health = Health(
            ping_port=int(os.environ["PING_PORT"]),
            host_health=f"stopwords_filter_{WORKER_ID}",
            name=f"stopwords_filter_{WORKER_ID}",
        )
        self.health.start()

    
    def process_abstract(self, text, in_language):
        if not isinstance(text, str):
            return ""

        actual_stop_words = stop_words_en if in_language == "en" else stop_words_fr if in_language == "fr" else set()

        words = re.findall(WORD_REGEX, text.lower())
        unique_filtered_words = []
        seen = set()
        for w in words:
            if w not in actual_stop_words and not re.fullmatch(NUMBER_REGEX, w) and w not in seen:
                seen.add(w)
                unique_filtered_words.append(w)
                
        return " ".join(unique_filtered_words)

    def _process_data(self, msg_id, batch):
        client_id, _ = separate_message_id(msg_id)

        if not self.progress.has(client_id, "batch", msg_id):
            processed_items = []
            for item in batch:
                clean_abstract = self.process_abstract(
                    item.get("abstract", ""), item.get("in_language", "")
                )
                processed_items.append({**item, "abstract": clean_abstract})

            if not self.progress.has(client_id, "q3", msg_id):
                payload_q3 = filter_fields(processed_items, ["abstract", "in_language"])
                self.output_queue_q3[int(msg_id.rsplit(":", 1)[1]) % WORD_MAP_AMOUNT].send(
                    message_protocol.internal.serialize_batch([msg_id, payload_q3])
                )
                self.progress.record(client_id, "q3", msg_id)

            if not self.progress.has(client_id, "q4", msg_id):
                destination = int(msg_id.rsplit(":", 1)[1]) % REPEATED_WORD_SUM_AMOUNT
                payload_q4 = filter_fields(processed_items, ["abstract"])
                self.output_queue_q4[destination].send(
                    message_protocol.internal.serialize_batch([msg_id, payload_q4])
                )
                self.progress.record(client_id, "q4", msg_id)

            if not self.progress.has(client_id, "q5", msg_id):
                payload_q5 = filter_fields(processed_items, ["date_modified", "abstract", "url"])
                for source_item, output_item in zip(batch, payload_q5):
                    output_item["abstract_present"] = source_item.get("abstract") is not None
                self.output_queue_q5[int(msg_id.rsplit(":", 1)[1]) % TOTAL_WORD_SUM_AMOUNT].send(
                    message_protocol.internal.serialize_batch([msg_id, payload_q5])
                )
                self.progress.record(client_id, "q5", msg_id)

            self.progress.record(client_id, "batch", msg_id)
        self._finish_ready(client_id)
    
    def _process_eof(self, client_id, total_batches):
        self.progress.expect(client_id, total_batches)
        self._finish_ready(client_id)
    
    def process_data_messsage(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)
        if cmd == message_protocol.constants.ExternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif cmd == message_protocol.constants.ExternalCommand.CMD_EOF:
            self._process_eof(*payload)
        ack()

    def _signal_handler(self, signum, frame):
        logging.debug("Signal %s received. Stopping StopWordsFilter worker...", signum)
        try:
            self.input_queue.stop_consuming()
        except Exception as e:
            logging.error("Error occurred while stopping input queue: %s", e)

    def _finish_ready(self, client=None):
        publishers = []
        publishers.extend(
            (f"eof_q5_{index}", self._send_eof_q5(index))
            for index in range(TOTAL_WORD_SUM_AMOUNT)
        )
        publishers.extend(
            (f"eof_q3_{index}", self._send_eof_q3(index))
            for index in range(WORD_MAP_AMOUNT)
        )
        publishers.extend(
            (f"eof_q4_{index}", self._send_eof_q4(index))
            for index in range(REPEATED_WORD_SUM_AMOUNT)
        )
        self.progress.finish_ready(client, publishers)

    def _send_eof_q3(self, index):
        def publish(client_id, total):
            count = self.progress.count_for_destination(client_id, index, WORD_MAP_AMOUNT)
            self.output_queue_q3[index].send(
                message_protocol.internal.serialize_eof([client_id, WORKER_ID, count])
            )
        return publish

    def _send_eof_q5(self, index):
        def publish(client_id, total):
            count = self.progress.count_for_destination(client_id, index, TOTAL_WORD_SUM_AMOUNT)
            self.output_queue_q5[index].send(message_protocol.internal.serialize_eof([client_id, WORKER_ID, count]))
        return publish

    def _send_eof_q4(self, index):
        def publish(client_id, total):
            count = self.progress.count_for_destination(client_id, index, REPEATED_WORD_SUM_AMOUNT)
            self.output_queue_q4[index].send(
                message_protocol.internal.serialize_eof([client_id, WORKER_ID, count])
            )
        return publish

    def start(self):
        logging.info("StopWordsFilter started")

        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)
        try:
            self._finish_ready()
            self.input_queue.start_consuming(self.process_data_messsage)
        finally:
            try:
                self.input_queue.close()
            except Exception as e:
                logging.error("Error occurred while closing input queue: %s", e)
            try:
                for queue in self.output_queue_q3:
                    queue.close()
            except Exception as e:
                logging.error("Error occurred while closing output queue q3: %s", e)
            try:
                for queue in self.output_queue_q4:
                    queue.close()
            except Exception as e:
                logging.error("Error occurred while closing output queue q4: %s", e)
            try:
                for queue in self.output_queue_q5:
                    queue.close()
            except Exception as e:
                logging.error("Error occurred while closing output queue q5: %s", e)
            self.health.close()



def main():
    configure_logging()
    stopwords_filter = StopWordsFilter()
    stopwords_filter.start()
    return 0


if __name__ == "__main__":
    main()
