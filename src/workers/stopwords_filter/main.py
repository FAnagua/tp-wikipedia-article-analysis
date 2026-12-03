import logging
import os, re, nltk
import signal

from common.logging_config import configure_logging
from common import middleware, message_protocol
from common.utils.filter_common import filter_fields
from common.utils.ids import separate_message_id
from common.utils.query_progress import QueryProgress


from nltk.corpus import stopwords

MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE_QUERY_3 = os.environ["OUTPUT_QUEUE_QUERY_3"]
OUTPUT_QUEUE_QUERY_4 = os.environ["OUTPUT_QUEUE_QUERY_4"]
OUTPUT_QUEUE_QUERY_5 = os.environ["OUTPUT_QUEUE_QUERY_5"]
REPEATED_WORD_SUM_AMOUNT = int(os.environ["SUM_AMOUNT"])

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

        self.output_queue_q3 = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE_QUERY_3
        )
        self.output_queue_q4 = [middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, f"{OUTPUT_QUEUE_QUERY_4}_{index}"
            )
            for index in range(self.config.REPEATED_WORD_SUM_AMOUNT)
        ]
        self.output_queue_q5 = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE_QUERY_5
        )
        self.progress = QueryProgress("stopwords_filter")

    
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


        try:
            if not self.progress.has(client_id, "batch", msg_id):
                processed_items = []
                for item in batch:
                    raw_abstract = item.get("abstract", "")
                    in_language = item.get("in_language", "")
                    clean_abstract = self.process_abstract(raw_abstract, in_language)
                    
                    item_copy = item.copy()
                    item_copy["abstract"] = clean_abstract
                    processed_items.append(item_copy)
                if not self.progress.has(client_id, "q4", msg_id):
                    if not self.progress.has(client_id, "q3", msg_id):
                        

                        payload_q3 = filter_fields(processed_items, ["abstract", "in_language"])
                        msg_q3 = [client_id, payload_q3]

                        self.output_queue_q3.send(message_protocol.internal.serialize_batch(msg_q3))
                        self.progress.record(client_id, "q3", msg_id)
                    payload_q4 = filter_fields(processed_items, ["abstract"])
                    msg_q4 = [msg_id, payload_q4]
                    
                    destination = int(msg_id.rsplit(":", 1)[1]) % self.config.REPEATED_WORD_SUM_AMOUNT
                    self.output_queue_q4[destination].send(message_protocol.internal.serialize_batch(msg_q4))
                    self.progress.record(client_id, "q4", msg_id)
                payload_q5 = filter_fields(processed_items, ["date_modified", "abstract", "url"])
                msg_q5 = [client_id, payload_q5]

                self.output_queue_q5.send(message_protocol.internal.serialize_batch(msg_q5))
                self.progress.record(client_id, "batch", msg_id)
            logging.debug("Lote procesado y distribuido a las colas de las queries 3, 4 y 5 con éxito.")
            
        except Exception as e:
            logging.error("Error procesando el mensaje: %s", e)
        return
    
    def _process_eof(self, client_id, total_batches):
        try:            
            self.output_queue_q3.send(message_protocol.internal.serialize_eof([client_id, total_batches]))
            for output_queue_q4 in self.output_queue_q4:
                output_queue_q4.send(message_protocol.internal.serialize_eof([client_id, total_batches]))
            self.output_queue_q5.send(message_protocol.internal.serialize_eof([client_id, total_batches]))
            logging.info("StopWordsFilter forwarded EOF for client %s to queries 3, 4, and 5", client_id)
                
        except Exception as e:
            logging.error("Error procesando el EOF: %s", e)
        return
    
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
        self.progress.finish_ready(client, [
            ("end_q1", self._send_end_q1),
            ("downloader_eof", self._send_downloader_eof),
        ])

    def start(self):
        logging.info("StopWordsFilter started")

        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)
        self._finish_ready()


        try:
            self.input_queue.start_consuming(self.process_data_messsage)
        finally:
            try:
                self.input_queue.close()
            except Exception as e:
                logging.error("Error occurred while closing input queue: %s", e)
            try:
                self.output_queue_q3.close()
            except Exception as e:
                logging.error("Error occurred while closing output queue q3: %s", e)
            try:
                self.output_queue_q4.close()
            except Exception as e:
                logging.error("Error occurred while closing output queue q4: %s", e)
            try:
                self.output_queue_q5.close()
            except Exception as e:
                logging.error("Error occurred while closing output queue q5: %s", e)



def main():
    configure_logging()
    stopwords_filter = StopWordsFilter()
    stopwords_filter.start()
    return 0


if __name__ == "__main__":
    main()
