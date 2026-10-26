import json
import logging
import os, re, nltk

from common import middleware, message_protocol

from nltk.corpus import stopwords

MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE_QUERY_3 = os.environ["OUTPUT_QUEUE_QUERY_3"]
OUTPUT_QUEUE_QUERY_4 = os.environ["OUTPUT_QUEUE_QUERY_4"]
OUTPUT_QUEUE_QUERY_5 = os.environ["OUTPUT_QUEUE_QUERY_5"]

nltk.download('stopwords', quiet=True)
stop_words_en = set(stopwords.words('english'))
stop_words_fr = set(stopwords.words('french'))


class StopWordsFilter:
    def __init__(self):
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )

        self.output_queue_q3 = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE_QUERY_3
        )
        self.output_queue_q4 = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE_QUERY_4
        )
        self.output_queue_q5 = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE_QUERY_5
        )
    
    def process_abstract(self, text, in_language):
        if not isinstance(text, str):
            return ""

        # actual_stop_words = stop_words_en if in_language == "en" else stop_words_fr if in_language == "fr" else set()
        actual_stop_words = stop_words_en

        text = text.lower()
        text = re.sub(r'[^a-zA-Z\s]', '', text)
        
        words = text.split()
        unique_filtered_words = []
        seen = set()
        for w in words:
            if w not in actual_stop_words and w not in seen:
                seen.add(w)
                unique_filtered_words.append(w)
                
        return " ".join(unique_filtered_words)

    def _process_data(self, client_id, batch):
        print(f"Client id: {client_id}")
        print(f"Processing data: {batch}")

        try:
            logging.info("Mensaje recibido en stopwords_filter, procesando...")

            for row in batch:
                print(f"Row: {row}")
            
            logging.info(f"Procesando lote de {len(batch)} items para client/batch: {client_id}")
            
            payload_q3 = []
            payload_q4 = []
            payload_q5 = []

            for item in batch:
                raw_abstract = item.get("abstract", "")
                in_language = item.get("in_language", "")
                clean_abstract = self.process_abstract(raw_abstract, in_language)
                
                # Extraer otros campos necesarios
                url = item.get("url", "")
                date_modified = item.get("date_modified", "")

                payload_q3.append([client_id, clean_abstract, in_language])
                
                payload_q4.append([client_id, clean_abstract])
                
                payload_q5.append([client_id, date_modified, clean_abstract, url])

            print(f"Payload for Query 3: {payload_q3}")
            print(f"Payload for Query 4: {payload_q4}")
            print(f"Payload for Query 5: {payload_q5}")
            # self.output_queue_q3.send(message_protocol.internal.serialize_batch(payload_q3))
            # self.queue_q3.send(message_protocol.internal.serialize([client_id, payload_q3]))
            # self.queue_q4.send(message_protocol.internal.serialize([client_id, payload_q4]))
            # self.queue_q5.send(message_protocol.internal.serialize([client_id, payload_q5]))

            logging.info("Lote procesado y distribuido a las colas de las queries 3, 4 y 5 con éxito.")
            
        except Exception as e:
            logging.error(f"Error procesando el mensaje: {e}")
        return
    
    def _process_eof(self, *args):
        print(f"Processing EOF: {args}")
        return
    
    def process_data_messsage(self, message, ack, nack):
        print(f"Received messageeeeeeeeeeeeeeeeeeeeeeeeeee: {message}")
        cmd, payload = message_protocol.internal.deserialize(message)
        print(f"Received message with cmd {cmd}")
        if cmd == message_protocol.constants.ExternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif cmd == message_protocol.constants.ExternalCommand.CMD_EOF:
            self._process_eof(payload)
        ack()

    def start(self):
        self.input_queue.start_consuming(self.process_data_messsage)

def main():
    stopwords_filter = StopWordsFilter()
    stopwords_filter.start()
    return 0


if __name__ == "__main__":
    main()