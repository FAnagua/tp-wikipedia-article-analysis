import logging
import threading

from common import message_protocol


class _InvalidCoordinatorMessage(Exception):
    """Raised when message does not follow the control protocol."""


class Coordinator:
    QUERY_COUNT = 1
    REPORT_COUNT = 2
    FINAL_EOF = 3

    def __init__(self, self_key, participant_keys, get_local_count, on_final):
        keys = tuple(dict.fromkeys(participant_keys))
        if not keys:
            raise ValueError("participant_keys cannot be empty")
        if self_key not in keys:
            raise ValueError("self_key must be included in participant_keys")

        self.self_key = self_key
        self.participant_keys = frozenset(keys)
        self._get_local_count = get_local_count
        self._on_final = on_final

        self._lock = threading.Lock()
        self._expected_totals_by_client = {}
        self._reports_by_client = {}

    def begin(self, client_id, expected_total, publisher):
        """Inicia la coordinación cuando este participante recibe el EOF del cliente.

        Registra el total esperado y el conteo local. Luego consulta a los demás
        participantes mediante QUERY_COUNT o finaliza directamente si ya
        cuenta con todos los reportes.
        """
        logging.info(
            "Starting coordination for %s, expecting %s messages",
            client_id,
            expected_total,
        )
        expected_total = int(expected_total)
        local_count = int(self._get_local_count(client_id))

        with self._lock:
            if client_id in self._expected_totals_by_client:
                logging.warning(
                    "Ignoring duplicate coordination start for %s", client_id
                )
                return

            self._expected_totals_by_client[client_id] = expected_total
            self._reports_by_client[client_id] = {
                self.self_key: local_count
            }
            message = self._evaluate_reports_locked(client_id)

        if message is None:
            message = message_protocol.internal.serialize_control_message(
                [self.QUERY_COUNT, self.self_key, client_id]
            )

        publisher.send(message)

    def handle_message(self, message, ack, nack, publisher):
        """Procesa los mensajes del protocolo recibidos por el exchange de control.
        """
        try:
            fields = message_protocol.internal.deserialize(message)
            if not isinstance(fields, list) or not fields:
                raise _InvalidCoordinatorMessage("Control message must be a non-empty list")
        except Exception as error:
            logging.warning("Discarding invalid coordination message: %s", error)
            return

        try:
            message_type = fields[0]
            if message_type == self.QUERY_COUNT:
                self._handle_query(fields, publisher)
            elif message_type == self.REPORT_COUNT:
                response = self._handle_report(fields)
                if response is not None:
                    publisher.send(response)
            elif message_type == self.FINAL_EOF:
                self._handle_final(fields)
            else:
                logging.warning("Ignoring unknown control message type: %r", message_type)
        except _InvalidCoordinatorMessage as error:
            logging.warning("Discarding invalid coordination message: %s", error)
            return
        except Exception:
            logging.exception("Failed to process coordination message")
            return

        ack()

    def _handle_query(self, fields, publisher):
        """Responde con un REPORT_COUNT con la cantidad de batches procesados localmente.

        El reporte se envía únicamente al participante que inició la consulta (sender_key)
        """
        if len(fields) != 3:
            raise _InvalidCoordinatorMessage("QUERY_COUNT expects [type, sender, client_id]")

        _, sender_key, client_id = fields

        if sender_key == self.self_key:
            return
        if sender_key not in self.participant_keys:
            logging.warning("Ignoring QUERY_COUNT from unknown participant %r", sender_key)
            return

        local_count = int(self._get_local_count(client_id))
        publisher.send_to(
            sender_key,
            message_protocol.internal.serialize_control_message(
                [self.REPORT_COUNT, self.self_key, client_id, local_count]
            ),
        )

    def _handle_report(self, fields):
        """Registra el conteo recibido y evalúa si la coordinación puede finalizar.

        Solo el participante que inició la coordinación debería recibir este mensaje
        """
        if len(fields) != 4:
            raise _InvalidCoordinatorMessage("REPORT_COUNT expects [type, sender, client_id, count]")

        _, sender_key, client_id, count = fields
        if sender_key not in self.participant_keys or sender_key == self.self_key:
            return None

        try:
            count = int(count)
        except (TypeError, ValueError) as error:
            raise _InvalidCoordinatorMessage("REPORT_COUNT count must be an integer") from error

        with self._lock:
            if client_id not in self._expected_totals_by_client:
                return None

            self._reports_by_client[client_id][sender_key] = count
            return self._evaluate_reports_locked(client_id)

    def _evaluate_reports_locked(self, client_id):
        """Evalúa los conteos reportados por los participantes.

        Si faltan reportes, espera su llegada. Si la suma coincide con el total
        esperado, genera FINAL_EOF. En caso contrario, actualiza el conteo local
        y solicita nuevamente los conteos mediante QUERY_COUNT
        """
        reports = self._reports_by_client[client_id]
        if len(reports) < len(self.participant_keys):
            return None

        accumulated_total = sum(reports.values())
        expected_total = self._expected_totals_by_client[client_id]

        if accumulated_total == expected_total:
            del self._reports_by_client[client_id]
            del self._expected_totals_by_client[client_id]
            logging.info(
                "Coordination complete for %s (%s messages)",
                client_id,
                accumulated_total,
            )

            return message_protocol.internal.serialize_control_message([self.FINAL_EOF, self.self_key, client_id])

        logging.warning(
            "Not all messages for %s have been processed: %s/%s. Retrying",
            client_id,
            accumulated_total,
            expected_total,
        )
        
        reports = {self.self_key: int(self._get_local_count(client_id))}
        self._reports_by_client[client_id] = reports
        return message_protocol.internal.serialize_control_message(
            [self.QUERY_COUNT, self.self_key, client_id]
        )

    def _handle_final(self, fields):
        """Procesa FINAL_EOF e invoca el callback para enviar los resultados.
        """
        if len(fields) != 3:
            raise _InvalidCoordinatorMessage("FINAL_EOF expects [type, sender_id, client_id]")
        _, sender_id, client_id = fields
        self._on_final(client_id, sender_id)

