import logging
import socket
import threading
import time
from typing import Callable, Dict, List, Optional, Tuple

from .protocol import CmdType, decode_message, encode_message
from common.logging_config import configure_logging


class BullyCoordinator:
    def __init__(
        self,
        node_id: int,
        prefix: str,
        total_entities: int,
        base_port: int = 9100,
        heartbeat_interval: float = 2.0,
        rpc_timeout: float = 1.0,
        on_leader_elected: Optional[Callable[[int], None]] = None,
    ):
        self.node_id = node_id
        self.prefix = prefix
        self.total_entities = total_entities
        self.base_port = base_port
        self.heartbeat_interval = heartbeat_interval
        self.rpc_timeout = rpc_timeout
        self.on_leader_elected = on_leader_elected

        self.all_keys: List[str] = [f"{prefix}_{i}" for i in range(total_entities)]
        self.my_key: str = f"{prefix}_{node_id}"
        self.my_port: int = base_port + node_id

        self.peers: Dict[int, tuple[str, int]] = {
            i: (f"{prefix}_{i}", base_port + i) for i in range(total_entities)
        }
        self.dead_peers: set[int] = set()

        self.lock = threading.Lock()
        self.leader_id: Optional[int] = None
        self.in_election: bool = False
        self.running: bool = False
        self.server_socket: Optional[socket.socket] = None
        self.server_socket_lock = threading.Lock()
        self.server_thread: Optional[threading.Thread] = None
        self.monitor_thread: Optional[threading.Thread] = None

    def _log(self, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        logging.debug(
            "[%s] [%s | leader=%s | elec=%s] %s", ts, self.my_key, self.leader_id, self.in_election, msg
        )

    def _recv_line(self, sock: socket.socket) -> Optional[Tuple[CmdType, int, str]]:
        buf = b""
        while not buf.endswith(b"\n"):
            chunk = sock.recv(4096)
            if not chunk:
                break
            buf += chunk
        if not buf:
            return None
        return decode_message(buf)

    def _send(self, target_id: int, cmd: CmdType, payload: str = "") -> Optional[Tuple[CmdType, int, str]]:
        if target_id not in self.peers:
            return None
        host, port = self.peers[target_id]
        raw = encode_message(cmd, self.node_id, payload)
        try:
            with socket.create_connection((host, port), timeout=self.rpc_timeout) as sock:
                sock.settimeout(self.rpc_timeout)
                sock.sendall(raw)
                return self._recv_line(sock)
        except OSError:
            return None

    def _handle_client(self, conn: socket.socket) -> None:
        with conn:
            conn.settimeout(self.rpc_timeout)
            msg = self._recv_line(conn)
            if not msg:
                return

            cmd, sender_id, _payload = msg

            if cmd == CmdType.ELECTION:
                self._log(f"Recibido {CmdType.ELECTION.value} desde ID={sender_id}")
                conn.sendall(encode_message(CmdType.OK, self.node_id))
                if self.node_id > sender_id:
                    threading.Thread(target=self.start_election).start()

            elif cmd == CmdType.COORDINATOR:
                with self.lock:
                    self.leader_id = sender_id
                    self.in_election = False
                self._log(f"Nuevo líder confirmado: ID={sender_id} ({self.prefix}_{sender_id})")
                conn.sendall(encode_message(CmdType.ACK, self.node_id))
                if self.on_leader_elected:
                    self.on_leader_elected(sender_id)

            elif cmd == CmdType.PING:
                with self.lock:
                    leader_str = str(self.leader_id) if self.leader_id is not None else "none"
                conn.sendall(encode_message(CmdType.PONG, self.node_id, leader_str))

    def _server_loop(self) -> None:
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind(("0.0.0.0", self.my_port))
            srv.listen(64)

            with self.server_socket_lock:
                if not self.running:
                    return
                self.server_socket = srv

            logging.debug("Servidor TCP escuchando en 0.0.0.0:%s", self.my_port)
            while self.running:
                try:
                    conn, _ = srv.accept()
                    threading.Thread(target=self._handle_client, args=(conn,)).start()
                except OSError:
                    break
        finally:
            with self.server_socket_lock:
                if self.server_socket is srv:
                    self.server_socket = None
            srv.close()

    def start_election(self) -> None:
        with self.lock:
            if not self.running or self.in_election:
                return
            self.in_election = True

        self._log(f"Iniciando {CmdType.ELECTION.value}...")
        higher_ids = sorted(i for i in self.peers if i > self.node_id)
        got_ok = False

        for id in higher_ids:
            resp = self._send(id, CmdType.ELECTION)
            if resp and resp[0] == CmdType.OK:
                self._log(f"Recibido {CmdType.OK.value} de ID={id}; espero {CmdType.COORDINATOR.value}")
                got_ok = True

        if not got_ok:
            self._become_coordinator()
            return

        time.sleep(self.rpc_timeout * 3)
        with self.lock:
            still_in_elec = self.in_election
            leader = self.leader_id

        if still_in_elec or leader is None:
            self._log(f"No llegó {CmdType.COORDINATOR.value} a tiempo; reintentando {CmdType.ELECTION.value}")
            with self.lock:
                self.in_election = False
            self.start_election()

    def _become_coordinator(self) -> None:
        with self.lock:
            self.leader_id = self.node_id
            self.in_election = False
            self.dead_peers.clear()

        self._log(f"Soy el nuevo {CmdType.COORDINATOR.value}; notificando al resto")
        for pid in sorted(self.peers):
            if pid != self.node_id:
                self._send(pid, CmdType.COORDINATOR)

        if self.on_leader_elected:
            self.on_leader_elected(self.node_id)

    def _monitor_loop(self) -> None:
        time.sleep(1.5)
        if not self.running:
            return
        self.start_election()

        while self.running:
            time.sleep(self.heartbeat_interval)
            if not self.running:
                return
            with self.lock:
                leader = self.leader_id
                in_elec = self.in_election

            if in_elec:
                continue

            if leader is None:
                self.start_election()
                continue

            if leader == self.node_id:                    
                for pid in sorted(self.peers):
                    if pid == self.node_id:
                        continue
                    resp = self._send(pid, CmdType.PING)
                    is_alive = resp is not None and resp[0] == CmdType.PONG

                    with self.lock:
                        was_dead = pid in self.dead_peers
                        if not is_alive and not was_dead:
                            self.dead_peers.add(pid)
                            self._log(f"Seguidor ID={pid} ({self.prefix}_{pid}) CAÍDO")
                        elif is_alive and was_dead:
                            self.dead_peers.remove(pid)
                            self._log(f"Seguidor ID={pid} ({self.prefix}_{pid}) REINTEGRADO")
                continue

            resp = self._send(leader, CmdType.PING)
            if resp is None or resp[0] != CmdType.PONG:
                self._log(f"Líder ID={leader} no responde -> disparando nueva {CmdType.ELECTION.value}")
                with self.lock:
                    self.leader_id = None
                self.start_election()

    def start(self) -> None:
        configure_logging()
        if self.running:
            return
        self.running = True
        self.server_thread = threading.Thread(target=self._server_loop)
        self.monitor_thread = threading.Thread(target=self._monitor_loop)
        self.server_thread.start()
        self.monitor_thread.start()

    def stop(self) -> None:
        self.running = False
        with self.server_socket_lock:
            if self.server_socket is not None:
                self.server_socket.close()

        current_thread = threading.current_thread()
        for thread in (self.server_thread, self.monitor_thread):
            if thread is not None and thread is not current_thread:
                thread.join()
