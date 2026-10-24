import logging
import socket
import signal

from common import message_protocol
from csv_reader import CsvReader
from config import Config
import time

## CAPAZ COVIENE TENER 2 THREAD UNO QUE ENVIA OTRO Q RECIVE UNIDOS PORUN QUEUE THREAD SAFE POR QUE SE TIENEN QUE ESPERAR LOS ACK DE CADA BATCH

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
        if self.server_socket:
            self.server_socket.shutdown(socket.SHUT_RDWR)

    def send_batches(self) -> None:
        for batch in self.csv_reader:
            message_protocol.external.send_msg(self.server_socket, message_protocol.constants.ExternalCommand.CMD_BATCH, batch)
            # Esperar ACK del servidor
            command, _ = message_protocol.external.recv_msg(self.server_socket)
            if command != message_protocol.constants.ExternalCommand.CMD_ACK:
                logging.error("Expected ACK command from server, but received a different command.")
                break

        message_protocol.external.send_msg(self.server_socket, message_protocol.constants.ExternalCommand.CMD_EOF)

        command, _ = message_protocol.external.recv_msg(self.server_socket)
        if command != message_protocol.constants.ExternalCommand.CMD_ACK:
            logging.error("Expected ACK command from server after EOF, but received a different command.")

def main() -> int:
    logging.basicConfig(level=logging.INFO)

    client = Client()

    try:
        client.connect()
        client.send_batches()
    except socket.error:
        if not client.closed:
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
