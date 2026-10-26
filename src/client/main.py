import logging
import socket
import signal
import csv
import queue
import threading
from asyncio import IncompleteReadError

from common import message_protocol
from csv_reader import CsvReader
from config import Config
import time

# El receptor lee el socket y pasa los ACK al emisor mediante una queue.

## El protocolo conviene que sea asi:
## 1. Cliente envia batch de registros
## 2. Servidor responde con un ACK de que recibio el batch

## en cada batch conviene que sea un diccionario ya que va a ser texto plano y no binario, 
# y el diccionario se puede serializar a json y enviar como string, y el servidor lo deserializa de json a diccionario y le es mas facil trabajar que tratar con columnas

class Client:
    def __init__(self):
        self.config = Config()
        self.csv_reader = CsvReader(self.config.INPUT_FILE, self.config.BATCH_SIZE)
        self.closed = False
        self.ack_queue = queue.Queue()
        self.responses_done = threading.Event()
        self.eof_sent = threading.Event()
        self.input_acked = False
        self.completed_queries = set()
        self.receiver_error = None
        self.server_socket: socket.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._prev_sigterm_handler = signal.signal(signal.SIGTERM, self.handle_sigterm)

    def connect(self) -> None:
        print(f"Connecting to server at {self.config.SERVER_HOST}:{self.config.SERVER_PORT}...")
        for attempt in range(5):
            try:
                self.server_socket.connect((self.config.SERVER_HOST, self.config.SERVER_PORT))
                logging.info(f"Connected to server at {self.config.SERVER_HOST}:{self.config.SERVER_PORT}")
                return
            except socket.error as e:
                logging.error(f"Connection attempt {attempt + 1} failed: {e}")
                if attempt < 4:
                    logging.info("Retrying in 5 seconds...")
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

    def receive_responses(self) -> None:
        commands = message_protocol.constants.ExternalCommand
        try:
            with open(self.config.OUTPUT_FILE, "w", newline="", encoding="utf-8") as output:
                writer = csv.DictWriter(output, fieldnames=["date_modified", "url"])
                writer.writeheader()
                output.flush()
                while not self.closed:
                    command, payload = message_protocol.external.recv_msg(self.server_socket)
                    if command == commands.CMD_ACK:
                        if self.eof_sent.is_set():
                            self.input_acked = True
                        self.ack_queue.put(command)
                    elif command == commands.CMD_RESULTS_QUERY_1:
                        writer.writerows(payload)
                        output.flush()
                        logging.info("Resultados Q1 recibidos: %s", len(payload))
                    elif command == commands.CMD_END_Q1:
                        self.completed_queries.add(1)
                        logging.info("Query 1 finalizada")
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
        for batch in self.csv_reader:
            message_protocol.external.send_msg(self.server_socket, message_protocol.constants.ExternalCommand.CMD_BATCH, batch)
            # Esperar ACK del servidor
            self.wait_for_ack()

        self.eof_sent.set()
        message_protocol.external.send_msg(self.server_socket, message_protocol.constants.ExternalCommand.CMD_EOF)

        self.wait_for_ack()

def main() -> int:
    logging.basicConfig(level=logging.INFO)

    client = Client()

    try:
        client.connect()
        client.run()
    except socket.error:
        if not client.closed or client.receiver_error is not None:
            logging.error("The connection with the server was lost")
            return 1
    except Exception as e:
        logging.error(e)
        return 2
    finally:
        if not client.closed:
            client.disconnect()



    return 0


if __name__ == "__main__":
    main()
