from common.logging_config import configure_logging
import os
import threading
import logging
import signal

import bully_entity
from health_monitor import HealthMonitor
from common.utils.health import Health

ID = int(os.environ["ID"])
BULLY_AMOUNT = int(os.environ["BULLY_AMOUNT"])
BULLY_PREFIX = os.environ.get("BULLY_PREFIX", "bully_node")
BULLY_BASE_PORT = int(os.environ.get("BULLY_BASE_PORT", "9100"))
HEARTBEAT_INTERVAL = float(os.environ.get("HEARTBEAT_INTERVAL", "2.0"))
RPC_TIMEOUT = float(os.environ.get("RPC_TIMEOUT", "1.0"))

MY_KEY = f"{BULLY_PREFIX}_{ID}"
ALL_KEYS = [f"{BULLY_PREFIX}_{i}" for i in range(BULLY_AMOUNT)]


# Necesita el healt_monitor
#woker_0,worker_1,worker_2,worker_3,worker_4
MONITORED_SERVICES = os.environ.get("MONITORED_SERVICES", "") # MONITORED_SERVICES es una lista de servicios separados por comas
PING_PORT = int(os.environ.get("PING_PORT"))
PONG_PORT = int(os.environ.get("PONG_PORT"))
MAX_RETRIES = int(os.environ.get("MAX_RETRIES", "3"))

class EntityWorker:
    def __init__(self):
        self.lock = threading.Lock()
        self.current_leader_id: int | None = None
        self.stop_requested = threading.Event()
        self.shutdown_signal = None

        self.coordinator = bully_entity.BullyCoordinator(
            node_id=ID,
            prefix=BULLY_PREFIX,
            total_entities=BULLY_AMOUNT,
            base_port=BULLY_BASE_PORT,
            heartbeat_interval=HEARTBEAT_INTERVAL,
            rpc_timeout=RPC_TIMEOUT,
            on_leader_elected=self._on_leader_elected,
        )

        self.health_monitor = HealthMonitor(
            host_health=MY_KEY,
            ping_port=PING_PORT,
            pong_port=PONG_PORT,
            max_retries=MAX_RETRIES,
            monitored_service_hosts= MONITORED_SERVICES.split(",") if MONITORED_SERVICES else [],
        )

        self.health = Health(
            ping_port=PING_PORT,
            host_health=MY_KEY,
            name=MY_KEY
        )
        self.health.start()  # para ver si esta vivo

    def _on_leader_elected(self, leader_id: int) -> None:
        with self.lock:
            if self.current_leader_id == leader_id:
                return
            self.current_leader_id = leader_id
        # role = "LÍDER" if leader_id == ID else "SEGUIDOR"
        # logging.info(f"[{MY_KEY}] Rol actual: {role} (líder={BULLY_PREFIX}_{leader_id})")
        if leader_id == ID:
            logging.info("[%s] Soy el líder. Iniciando HealthMonitor.", MY_KEY)
            self.health_monitor.start()
        else:
            logging.info("[%s] No soy el líder. Deteniendo HealthMonitor si estaba corriendo.", MY_KEY)
            self.health_monitor.stop()

    def _handle_shutdown_signal(self, signum, _frame) -> None:
        self.shutdown_signal = signal.Signals(signum).name
        self.stop_requested.set()

    def run(self) -> None:
        configure_logging()
        logging.info("[%s] Watchdog started. Peers: %s", MY_KEY, ALL_KEYS)
        signal.signal(signal.SIGINT, self._handle_shutdown_signal)
        signal.signal(signal.SIGTERM, self._handle_shutdown_signal)
        try:
            self.coordinator.start()
            while not self.stop_requested.wait():
                pass
        finally:
            if self.shutdown_signal is not None:
                logging.info(
                    "[%s] Deteniendo watchdog por %s.", MY_KEY, self.shutdown_signal
                )
            self.close()

    def close(self) -> None:
        self.coordinator.stop()
        self.health_monitor.close()
        self.health.close()


if __name__ == "__main__":
    EntityWorker().run()
