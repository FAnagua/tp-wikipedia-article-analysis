import threading
import socket
import logging
from common.message_protocol import health_protocol

class Health:
    def __init__(self, ping_port, host_health, name):
        self.ping_port = ping_port
        self.host_health = host_health
        self.name = name
        self.socket_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket_udp.bind((self.host_health, self.ping_port))
        self.stop_running = threading.Event()
        self.stop_running.clear()
        self.thread = None

    def _health_run(self):
        logging.info("Healing process started.")

        while not self.stop_running.is_set():

            try:
                data , addr = health_protocol.receive_health_message(self.socket_udp, timeout=5)
            except health_protocol.SocketTimeOutException:
                logging.warning("Timeout while waiting for health message.")
                continue
            except OSError as error:
                if self.stop_running.is_set():
                    break
                logging.warning(f"Socket error while receiving health message: {error}")
                continue

            try:
                command = health_protocol.deserialize_ping(data)
            except Exception as e:
                logging.warning(f"Error deserializing health message: {e}")
                continue

            try:
                if command == health_protocol.HealthCommand.CMD_PING:
                    logging.info(f"Received PING from {addr}. Sending PONG.")
                    health_protocol.send_health_message(self.socket_udp, addr, health_protocol.HealthCommand.CMD_PONG, self.name)
                else:
                    logging.warning(f"Received unknown command: {command} from {addr}.")
            except Exception as e:
                logging.warning(f"Error sending health message: {e}")

        # self.logger.info("Healing process completed.")

    def start(self):
        logging.basicConfig(level=logging.INFO)
        self.thread = threading.Thread(target=self._health_run)
        self.thread.start()
        #self.thread.join()

    def join(self):
        if self.thread is not None:
            self.thread.join()

    def close(self):
        self.stop_running.set()
        self.socket_udp.close()
        self.join()
