import threading
import logging
import socket
import docker
from common.message_protocol import health_protocol
from common.logging_config import configure_logging

class HealthMonitor:
    def __init__(
        self,
        host_health,
        ping_port,    
        pong_port,
        max_retries,
        monitored_service_hosts,
    ):
        self.socket_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket_udp.bind((host_health, pong_port))
        self.ping_port = ping_port
        self.max_retries = max_retries
        self.stop_running = threading.Event()
        self.monitored_service_hosts = monitored_service_hosts # todos los servicios que tengo que monitoreas
        self.thread = None
        self.thread_lock = threading.Lock()
        self.miss_count_by_service = {}
        for service in self.monitored_service_hosts:
            self.miss_count_by_service[service] = 0

        self.docker_client = docker.from_env()
    
    def _send_pings(self):
        message = health_protocol.serialize_ping()
        for service in self.monitored_service_hosts:
            try:
                self.socket_udp.sendto(message, (service, self.ping_port))
            except Exception as e:
                logging.warning("Error sending PING to %s: %s", service, e)

    def revive_service(self, service):
        try:
            container = self.docker_client.containers.get(service)
            container.restart()
            logging.info("Service %s has been restarted.", service)
        except docker.errors.NotFound:
            logging.error("Service %s not found. Cannot restart.", service)
        except Exception as e:
            logging.error("Error restarting service %s: %s", service, e)

    def _process_pongs(self, results):

        for service in self.monitored_service_hosts:
            if service in results:
                self.miss_count_by_service[service] = 0
            else:
                self.miss_count_by_service[service] += 1
                if self.miss_count_by_service[service] >= self.max_retries:
                    logging.warning("Service %s is considered down after %s missed PONGs.", service, self.max_retries)
                    # revivir el nodo
                    self.revive_service(service)
                    self.miss_count_by_service[service] = 0  # Revivido

    def check_health(self):
        results = set()

        while True:

            try:
                data, addr = health_protocol.receive_health_message(self.socket_udp, timeout=5)
                command, service_name = health_protocol.deserialize_pong(data)
                if command == health_protocol.HealthCommand.CMD_PONG:
                    logging.debug("Received PONG from %s at %s.", service_name, addr)
                    results.add(service_name)
                else:
                    logging.warning("Received unknown command: %s from %s.", command, addr)
            except health_protocol.SocketTimeOutException:
                logging.debug("Timeout while waiting for health message.")
                break
            except OSError as e:
                logging.warning("Socket error while receiving health message: %s", e)
                # aca tendria que poner algun if en caso de haga un close
                if self.stop_running.is_set():
                    break
            except Exception as e:
                logging.warning("Error processing health message: %s", e)

        # tiene q haber algun if para no revivir nodos cuando el socket esta cerrado
        if not self.stop_running.is_set():
            self._process_pongs(results)

    def _health_run(self):
        logging.debug("Health monitor started.")

        while not self.stop_running.is_set():
            self._send_pings()
            self.check_health()
            self.stop_running.wait(2)  # Para no saturar de pings

        logging.debug("Health monitor stopped.")
    
    def start(self):
        configure_logging()
        with self.thread_lock:
            if self.thread is not None and self.thread.is_alive():
                return

            self.stop_running.clear()
            self.thread = threading.Thread(target=self._health_run)
            self.thread.start()

    def stop(self):
        with self.thread_lock:
            self.stop_running.set()
            if self.thread is not None and self.thread.is_alive():
                self.thread.join()

    def close(self):
        with self.thread_lock:
            self.stop_running.set()
            self.socket_udp.close()
            if self.thread is not None and self.thread.is_alive():
                self.thread.join()
        logging.debug("Health monitor socket closed.")

    def join(self):
        with self.thread_lock:
            if self.thread is not None and self.thread.is_alive():
                self.thread.join()
