import os
import threading
import time
import logging

from bully_entity import BullyCoordinator

ID = int(os.environ["ID"])
BULLY_AMOUNT = int(os.environ["BULLY_AMOUNT"])
BULLY_PREFIX = os.environ.get("BULLY_PREFIX", "bully_node")
BULLY_BASE_PORT = int(os.environ.get("BULLY_BASE_PORT", "9100"))
HEARTBEAT_INTERVAL = float(os.environ.get("HEARTBEAT_INTERVAL", "2.0"))
RPC_TIMEOUT = float(os.environ.get("RPC_TIMEOUT", "1.0"))

MY_KEY = f"{BULLY_PREFIX}_{ID}"
ALL_KEYS = [f"{BULLY_PREFIX}_{i}" for i in range(BULLY_AMOUNT)]


class EntityWorker:
    def __init__(self):
        self.lock = threading.Lock()
        self.current_leader_id: int | None = None

        self.coordinator = BullyCoordinator(
            node_id=ID,
            prefix=BULLY_PREFIX,
            total_entities=BULLY_AMOUNT,
            base_port=BULLY_BASE_PORT,
            heartbeat_interval=HEARTBEAT_INTERVAL,
            rpc_timeout=RPC_TIMEOUT,
            on_leader_elected=self._on_leader_elected,
        )

    def _on_leader_elected(self, leader_id: int) -> None:
        with self.lock:
            self.current_leader_id = leader_id
        role = "LÍDER" if leader_id == ID else "SEGUIDOR"
        logging.info(f"[{MY_KEY}] Rol actual: {role} (líder={BULLY_PREFIX}_{leader_id})")

    def run(self) -> None:
        logging.basicConfig(level=logging.INFO)
        logging.info(f"[{MY_KEY}] Arrancando en grupo {ALL_KEYS}")
        self.coordinator.start()
        try:
            while True:
                time.sleep(5)
        except KeyboardInterrupt:
            self.coordinator.stop()


if __name__ == "__main__":
    EntityWorker().run()