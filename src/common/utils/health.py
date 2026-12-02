import threading
import socket
import logging
from common.message_protocol import health_protocol
from common.logging_config import configure_logging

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
        logging.debug("Healing process started.")

        while not self.stop_running.is_set():

            try:
                data , addr = health_protocol.receive_health_message(self.socket_udp, timeout=5)
            except health_protocol.SocketTimeOutException:
                logging.debug("Timeout while waiting for health message.")
                continue
            except OSError as error:
                if self.stop_running.is_set():
                    break
                logging.warning("Socket error while receiving health message: %s", error)
                continue

            try:
                command = health_protocol.deserialize_ping(data)
            except Exception as e:
                logging.warning("Error deserializing health message: %s", e)
                continue

            try:
                if command == health_protocol.HealthCommand.CMD_PING:
                    logging.debug("Received PING from %s. Sending PONG.", addr)
                    health_protocol.send_health_message(self.socket_udp, addr, health_protocol.HealthCommand.CMD_PONG, self.name)
                else:
                    logging.warning("Received unknown command: %s from %s.", command, addr)
            except Exception as e:
                logging.warning("Error sending health message: %s", e)

        # self.logger.info("Healing process completed.")

    def start(self):
        configure_logging()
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
