import logging

from config import Config
from common import middleware, message_protocol
from collections import defaultdict

class WordReducer:
    def __init__(self):
        self.config = Config()
        self.input_exchenge = middleware.MessageMiddlewareExchangeRabbitMQ(
            self.config.MOM_HOST, 
            self.config.REDUCER_PREFIX, 
            [f"{self.config.REDUCER_PREFIX}_{self.config.ID}"]
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, self.config.OUTPUT_QUEUE
        )
        self.english_words = defaultdict(set)
        self.french_words = defaultdict(set)
        self.sent_words = defaultdict(set)

    def _process_batch(self, client_id, batch):
        #logging.info(f"Processing batch for client_id: {client_id}, batch size: {len(batch)}")
        shared_words = set()

        for word, language in batch:

            if language == "en":

                if word in self.french_words[client_id]: # Buscar en un set en promedio es O(1)
                    if word not in self.sent_words[client_id]:
                        shared_words.add(word)

                self.english_words[client_id].add(word)

            elif language == "fr":

                if word in self.english_words[client_id]:
                    if word not in self.sent_words[client_id]:
                        shared_words.add(word)

                self.french_words[client_id].add(word)

        if shared_words:

            words = list(shared_words)

            self.output_queue.send(
                message_protocol.internal.serialize_results_query_3([client_id, words])
            )

            self.sent_words[client_id].update(shared_words)

    def _process_eof(self, client_id, total_messages):
        logging.info(f"Received EOF from client {client_id}. Total messages processed: {total_messages}")
        self.english_words.pop(client_id, None)
        self.french_words.pop(client_id, None)
        self.sent_words.pop(client_id, None)
        self.output_queue.send(
            message_protocol.internal.serialize_end_q3(client_id)
        )

    def process_message(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)

        if cmd == message_protocol.internal.constants.InternalCommand.CMD_BATCH:
            self._process_batch(*payload)
        elif cmd == message_protocol.internal.constants.InternalCommand.CMD_EOF:
            self._process_eof(*payload)

        ack()  

    def start(self):
        logging.info("WordReducer started and waiting for messages...")
        self.input_exchenge.start_consuming(self.process_message)

def main():
    logging.basicConfig(level=logging.INFO)

    word_reducer = WordReducer()

    word_reducer.start()

    return

if __name__ == "__main__":
    main()