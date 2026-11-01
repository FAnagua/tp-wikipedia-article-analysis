import logging
import zlib
import random

from config import Config
from common import message_protocol, middleware
from collections import defaultdict
# Mapeo de palabras y su idioma correspondiente

# Necesito saber la cantidad de reducers que hay para poder enviarle a cada uno un batch de datos, y que 
# cada uno haga su mapeo de palabras y su idioma correspondiente

def get_key_index(word: str, total_aggregators: int):
    key = f"{word}".encode("utf-8")
    return zlib.crc32(key) % total_aggregators

class WordMap:
    def __init__(self):
        self.config = Config()
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, self.config.INPUT_QUEUE
        )
        self.data_ouput_exchange = [
            middleware.MessageMiddlewareExchangeRabbitMQ(
                self.config.MOM_HOST,
                self.config.REDUCER_PREFIX,
                [f"{self.config.REDUCER_PREFIX}_{i}"],
            )
            for i in range(self.config.REDUCER_AMOUNT)
        ]
        # batches[client_id][reducer_id] = lista de palabras
        self.batches = defaultdict(
            lambda: defaultdict(list)
        )
        # Una lista de batchs (por la cantidad de reducers) para ir acumulando los datos y enviarlos a los reducers 
        # (y verificar si se llego al limite de batch_size)

        # Voy a tener que calcular el hash(word) % num_reducers para saber a que reducer le corresponde cada palabra, 
        # y asi ir armando los batchs de datos para cada reducer, mediante se proceso de mapeo de palabras y su idioma correspondiente

        # Tengo que direnciar bien la cantiddad de menssajes que recibo (y proceso) y la cantidadd de mensajes que envio


    def _send_batches_to_reducers(self, client_id, reducer_id):

        if self.batches[client_id][reducer_id]:
            self.data_ouput_exchange[reducer_id].send(
                message_protocol.internal.serialize_batch(
                    [client_id, self.batches[client_id][reducer_id]]
                )
            )
            self.batches[client_id][reducer_id] = []  # se limpia el batch despues de enviarlo al reducer

    def _process_batch(self,client_id ,batch):
        #logging.info(f"Processing batch for client_id: {client_id}, batch size: {len(batch)}")
        for item in batch:
            language = item.get("in_language")

            for word in item.get("abstract", "").split():
                reducer_index = get_key_index(word, self.config.REDUCER_AMOUNT)
                self.batches[client_id][reducer_index].append((word, language)) # {"word": word, "language": language}
                if len(self.batches[client_id][reducer_index]) >= self.config.BATCH_SIZE:
                    self._send_batches_to_reducers(client_id, reducer_index)

    def _process_eof(self, client_id, total_messages):
        self._flush_client(client_id)
        index_rand_renducer = random.randint(0, self.config.REDUCER_AMOUNT - 1)
        # puse 100 porque no hay un contador de mensajes enviados al reducer, 
        # pero lo ideal seria enviar la cantidad real de mensajes enviados al reducer
        # el eof lo envia unicamente el coorinador de los mapper que tiene que ver
        # que se procesaron todos los mensajes de un cliente y que se enviaron todos los batchs a los reducers
        # y luego todos le envian al coorninador cuantos mensajes procesaron y luego cuantos mensajes enviaron a los reducers, 
        # y el coordinador hace la suma de todos los mensajes enviados a los reducers y 
        # le envia el eof a un reducer random para que este le envie el eof al cliente
        self.data_ouput_exchange[index_rand_renducer].send(
            message_protocol.internal.serialize_eof([client_id, 100]) 
        )

    def _flush_client(self, client_id: int):
        for reducer_id in range(self.config.REDUCER_AMOUNT):
            self._send_batches_to_reducers(client_id, reducer_id)

        self.batches.pop(client_id, None)

    def process_data(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)

        if cmd == message_protocol.internal.constants.InternalCommand.CMD_BATCH:
            self._process_batch(*payload)
        elif cmd == message_protocol.internal.constants.InternalCommand.CMD_EOF:
            if self.config.REDUCER_AMOUNT == 1:
                self._process_eof(*payload)
            else:
                logging.warning("Q3 completion requires EOF coordination between word mappers")

        ack()

    def start(self):
        logging.info("WordMap started and waiting for messages...")
        self.input_queue.start_consuming(self.process_data)

def main() -> int:
    logging.basicConfig(level=logging.INFO)

    word_map = WordMap()

    word_map.start()

    return 0

if __name__ == "__main__":
    main()