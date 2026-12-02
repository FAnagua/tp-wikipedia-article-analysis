import logging
import threading

from common import message_protocol, middleware

from enum import Enum, auto


class CoordinatorMode(Enum):
    BROADCAST_EOF = auto()
    QUERY_NEXT_STAGE = auto()
    FINAL_EOF = auto()


class CoordinatorB:
    QUERY_COUNT_RECV = 1
    REPORT_COUNT_RECV = 2
    QUERY_COUNT_SEND = 3
    REPORT_COUNT_SEND = 4
    RELEASE_RESOURCES = 5
    FINAL_EOF = 6

    def __init__(self, 
                 self_key, 
                 participant_keys, 
                 on_final,
                 mom_host,
                 name_exchange,
                 get_local_count_message_recv, 
                 get_local_count_message_send,
                 release_resources,
                 mode):
        keys = tuple(dict.fromkeys(participant_keys))
        if not keys:
            raise ValueError("participant_keys cannot be empty")
        if self_key not in keys:
            raise ValueError("self_key must be included in participant_keys")

        self.self_key = self_key
        self.participant_keys = frozenset(keys)
        self._get_local_count_message_recv = get_local_count_message_recv
        self._get_local_count_message_send = get_local_count_message_send
        self._release_resources = release_resources
        self._on_final = on_final
        self.mode = mode

        self._data_lock = threading.Lock()
        self._publisher_lock = threading.Lock()
        self._expected_totals_by_client = {}
        self._reports_recv_by_client = {}
        self._reports_send_by_client = {}

        self.control_publisher_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            mom_host, name_exchange, participant_keys
        )

        self.control_consumer_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            mom_host, name_exchange, [self_key]
        )

    def start_consuming(self):
        try:
            self.control_consumer_exchange.start_consuming(self.handle_message)
        except Exception as e:
            logging.error("Error while consuming control messages: %s", e)
        finally:
            try:
                self.control_consumer_exchange.close()
            except Exception as e:
                logging.error(
                    "Error occurred while closing control consumer exchange: %s", e
                )

    def begin(self, client_id, expected_total):
        logging.info(f"CoordinatorB: Begin coordination for client {client_id} with expected total {expected_total}")
        with self._data_lock:
            self._expected_totals_by_client[client_id] = expected_total
            # self._reports_by_client[client_id] = []

        self.request_count_recv(client_id)

    def request_count_recv(self, client_id):
        message = message_protocol.internal.serialize_control_message(
            [self.QUERY_COUNT_RECV, [self.self_key, client_id]]
        )

        with self._publisher_lock:
            self.control_publisher_exchange.send(message)

    def handle_message(self, message, ack, nack):
        cmd , payload = message_protocol.internal.deserialize(message)

        if cmd == self.QUERY_COUNT_RECV:
            self.handle_query_count_recv(*payload)
        elif cmd == self.REPORT_COUNT_RECV:
            self.handle_report_count_recv(*payload)
        elif cmd == self.QUERY_COUNT_SEND:
            self.handle_query_count_send(*payload)
        elif cmd == self.REPORT_COUNT_SEND:
            self.handle_report_count_send(*payload)
        elif cmd == self.FINAL_EOF:
            self._on_final(*payload)
        elif cmd == self.RELEASE_RESOURCES:
            self.handle_release_resources(*payload)

        ack()

    def handle_query_count_recv(self,coodinator_id ,client_id):
        local_count_recv = self._get_local_count_message_recv(client_id)
        
        message = message_protocol.internal.serialize_control_message(
            [self.REPORT_COUNT_RECV, [self.self_key, client_id, local_count_recv]]
        )
        with self._publisher_lock:
            self.control_publisher_exchange.send_to(coodinator_id, message)

    def handle_report_count_recv(self, sender_id, client_id, count):
        with self._data_lock: # CUIDADO
            responses_client = self._reports_recv_by_client.setdefault(client_id, {}) # creo que esto no necesita lock porque es un dict de dicts y cada cliente es independiente
            responses_client[sender_id] = count
            retry = True

            if len(responses_client) < len(self.participant_keys):
                return

            total_count = sum(responses_client.values())
            expected_total = self._expected_totals_by_client.get(client_id)

            self._reports_recv_by_client.pop(client_id, None)

            if total_count == expected_total:
                self._expected_totals_by_client.pop(client_id, None)
                retry = False

            if retry:
                #logging.info(f"Retraying count coordination for client {client_id}. Total count {total_count} does not match expected total {expected_total}.")
                self.request_count_recv(client_id)
            else:
                logging.info(f"Finished coordination for client {client_id}. Total count matches expected total.")
                self.on_count_confirmed(client_id)

    def handle_query_count_send(self, coodinator_id, client_id): # aca estoy seguro que voy a enviar todos los q envie y no me queda ninguno
        local_count_send = self._get_local_count_message_send(client_id)
        
        message = message_protocol.internal.serialize_control_message(
            [self.REPORT_COUNT_SEND, [self.self_key, client_id, local_count_send]]
        )
        with self._publisher_lock:
            self.control_publisher_exchange.send_to(coodinator_id, message)

    def handle_report_count_send(self, sender_id, client_id, count):
        responses_client = self._reports_send_by_client.setdefault(client_id, {}) # creo que esto no necesita lock porque es un dict de dicts y cada cliente es independiente
        responses_client[sender_id] = count


        if len(responses_client) < len(self.participant_keys):
            return
        
        total_count = sum(responses_client.values())

        self._reports_send_by_client.pop(client_id, None)

        with self._publisher_lock:
            self.control_publisher_exchange.send_excluded(
                [self.self_key],
                message_protocol.internal.serialize_control_message(
                    [self.RELEASE_RESOURCES, [client_id]]
                )
            )

        self._on_final(client_id, total_count)

    def handle_release_resources(self, client_id):
        self._release_resources(client_id)

    def on_count_confirmed(self, client_id):

        if self.mode == CoordinatorMode.BROADCAST_EOF:
            self.broadcast_eof(client_id)

        elif self.mode == CoordinatorMode.QUERY_NEXT_STAGE:
            self.query_next_stage(client_id)

        elif self.mode == CoordinatorMode.FINAL_EOF:
            self.send_final_eof(client_id)

    def query_next_stage(self, client_id):
        message = message_protocol.internal.serialize_control_message(
            [self.QUERY_COUNT_SEND, [self.self_key, client_id]]
        )
        with self._publisher_lock:
            self.control_publisher_exchange.send(message)

    def broadcast_eof(self, client_id):
        message = message_protocol.internal.serialize_control_message(
            [self.FINAL_EOF, [client_id]]
        )
        with self._publisher_lock:
            self.control_publisher_exchange.send(message)

    def send_final_eof(self, client_id):
        with self._publisher_lock:
            self.control_publisher_exchange.send_excluded(
                [self.self_key],
                message_protocol.internal.serialize_control_message(
                    [self.RELEASE_RESOURCES, [client_id]]
                )
            )
        self._on_final(client_id)

    def stop_consuming_threadsafe(self):
        try:
            self.control_consumer_exchange.stop_consuming_threadsafe()
        except Exception as e:
            logging.error("Error while stopping control consumer exchange: %s", e)

    def close(self):
        try:
            self.control_publisher_exchange.close()
        except Exception as e:
            logging.error(
                "Error occurred while closing control publisher exchange: %s", e
            )
        try:
            self.control_consumer_exchange.close()
        except Exception as e:
            logging.error(
                "Error occurred while closing control consumer exchange: %s", e
            )
    