import logging
import socket
import signal
import queue
import threading
from asyncio import IncompleteReadError

from common.logging_config import configure_logging
from common import message_protocol
from parquet_reader import ParquetReader
from csv_writer import CsvWriter
from config import Config
import time

from pathlib import Path

# El receptor lee el socket y pasa los ACK al emisor mediante una queue.

## El protocolo conviene que sea asi:
## 1. Cliente envia batch de registros
## 2. Servidor responde con un ACK de que recibio el batch

## en cada batch conviene que sea un diccionario ya que va a ser texto plano y no binario, 
# y el diccionario se puede serializar a json y enviar como string, y el servidor lo deserializa de json a diccionario y le es mas facil trabajar que tratar con columnas

class Client:
    def __init__(self):
        self.config = Config()
        self.parquet_reader = ParquetReader(
            self.config.INPUT_DIR, self.config.BATCH_SIZE, self.config.MAX_INPUT_FILES
        )
        self.closed = False
        self.ack_queue = queue.Queue()
        self.responses_done = threading.Event()
        self.eof_sent = threading.Event()
        self.input_acked = False
        self.completed_queries = set()
        self.receiver_error = None
        self.server_socket: socket.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._prev_sigterm_handler = signal.signal(signal.SIGTERM, self.handle_sigterm)
        self.numb_images_downloaded = 0

    def connect(self) -> None:
        logging.debug("Connecting to server at %s:%s", self.config.SERVER_HOST, self.config.SERVER_PORT)
        for attempt in range(5):
            try:
                self.server_socket.connect((self.config.SERVER_HOST, self.config.SERVER_PORT))
                logging.info("Connected to server at %s:%s", self.config.SERVER_HOST, self.config.SERVER_PORT)
                return
            except socket.error as e:
                logging.debug("Connection attempt %s failed: %s", attempt + 1, e)
                if attempt < 4:
                    logging.debug("Retrying connection shortly...")
                    time.sleep(2)
                else:
                    logging.error("Max connection attempts reached. Exiting.")
                    raise
        #self.server_socket.connect((self.config.SERVER_HOST, self.config.SERVER_PORT))

    def handle_sigterm(self, signum, frame) -> None:
        logging.info("Recieved SIGTERM signal")
        self.closed = True
        self.disconnect()

        if callable(self._prev_sigterm_handler):
            self._prev_sigterm_handler(signum, frame)


    def disconnect(self) -> None:
        self.closed = True
        self.ack_queue.put(ConnectionAbortedError("Client disconnected"))
        self.responses_done.set()
        if self.server_socket:
            try:
                self.server_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self.server_socket.close()

    def wait_for_ack(self) -> None:
        if self.closed:
            raise ConnectionAbortedError("Client disconnected")
        response = self.ack_queue.get()
        if isinstance(response, Exception):
            raise response

    def save_image(self, image_content: bytes) -> str:
        if not image_content:
            logging.debug("No image content to save.")
            return ""
        images_dir = Path(self.config.PATH_TO_IMAGES)
        images_dir.mkdir(parents=True, exist_ok=True)
        self.numb_images_downloaded += 1

        image_filename = f"image_{self.numb_images_downloaded}.img"
        image_path = images_dir / image_filename
        image_path.write_bytes(image_content)
        # with open(image_path, "wb") as image_file:
        #     image_file.write(image_content)

        return str(image_path)

    def receive_responses(self) -> None:
        commands = message_protocol.constants.ExternalCommand
        try:
            with CsvWriter(self.config.OUTPUT_CONFIGS) as csv_writer:
                while not self.closed:
                    command, payload = message_protocol.external.recv_msg(self.server_socket)
                    if command == commands.CMD_ACK:
                        if self.eof_sent.is_set():
                            self.input_acked = True
                        self.ack_queue.put(command)
                    elif command == commands.CMD_RESULTS_QUERY_1:
                        logging.debug("Resultados Q1 recibidos: %s", len(payload))
                        csv_writer.write(1, payload)
                    elif command == commands.CMD_RESULTS_QUERY_2:
                        logging.debug("Resultados Q2 recibidos: %s", len(payload))
                        payload[0]["image_path"] = self.save_image(payload[0].pop("image"))
                        csv_writer.write(2, payload)
                    elif command == commands.CMD_END_Q1:
                        self.completed_queries.add(1)
                        logging.info("Query 1 finalizada")
                    elif command == commands.CMD_END_Q2:
                        self.completed_queries.add(2)
                        logging.info("Query 2 finalizada")
                    elif command == commands.CMD_RESULTS_QUERY_4:
                        logging.debug("Resultados Q4 recibidos: %s", len(payload))
                        formated_payload = [{"word": word, "amount": amount} for word, amount in payload]
                        csv_writer.write(4, formated_payload)
                    elif command == commands.CMD_END_Q4:
                        self.completed_queries.add(4)
                        logging.info("Query 4 finalizada")
                    elif command == commands.CMD_RESULTS_QUERY_3:
                        logging.debug("Resultados Q3 recibidos: %s", len(payload))
                        fomated_payload = [{"shared_word": word} for word in payload]
                        csv_writer.write(3, fomated_payload)
                    elif command == commands.CMD_END_Q3:
                        self.completed_queries.add(3)
                        logging.info("Query 3 finalizada")
                    elif command == commands.CMD_RESULTS_QUERY_5:
                        logging.debug("Resultados Q5 recibidos: %s", len(payload))
                        formated_payload = [{"url": url, "word_count": word_count} for url, word_count in payload]
                        csv_writer.write(5, formated_payload)
                    elif command == commands.CMD_END_Q5:
                        self.completed_queries.add(5)
                        logging.info("Query 5 finalizada")
                    else:
                        raise ValueError(f"Unexpected response command: {command}")
                    if self.input_acked and len(self.completed_queries) == self.config.EXPECTED_QUERYS:
                        self.responses_done.set()
                        return
        except Exception as e:
            if not self.closed:
                if isinstance(e, IncompleteReadError):
                    e = ConnectionError("Server disconnected before completion")
                self.receiver_error = e
                self.ack_queue.put(e)
                self.responses_done.set()

    def run(self) -> None:
        receiver = threading.Thread(target=self.receive_responses, name="response-receiver")
        receiver.start()
        try:
            self.send_batches()
            self.responses_done.wait()
            if self.receiver_error is not None:
                raise self.receiver_error
        except Exception as e:
            if not self.closed:
                self.receiver_error = e
            raise
        finally:
            self.disconnect()
            receiver.join()

    def send_batches(self) -> None:
        for batch in self.parquet_reader:
            message_protocol.external.send_msg(self.server_socket, message_protocol.constants.ExternalCommand.CMD_BATCH, batch)
            # Esperar ACK del servidor
            self.wait_for_ack()

        self.eof_sent.set()
        logging.info("Sent EOF; waiting for query results")
        message_protocol.external.send_msg(self.server_socket, message_protocol.constants.ExternalCommand.CMD_EOF)

        self.wait_for_ack()

def main() -> int:
    configure_logging()
    started_at = time.perf_counter()
    client = None

    try:
        client = Client()
        client.connect()
        client.run()
    except socket.error:
        if client is None or not client.closed or client.receiver_error is not None:
            logging.error("The connection with the server was lost")
            return 1
    except Exception as e:
        logging.error(e)
        return 2
    finally:
        if client is not None and not client.closed:
            client.disconnect()
        logging.info("Tiempo de ejecución del cliente: %.3f segundos", time.perf_counter() - started_at)

    return 0


if __name__ == "__main__":
    main()
