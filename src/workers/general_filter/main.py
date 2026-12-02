import logging
import json
import re
import threading
import signal

from config import Config
from common.logging_config import configure_logging
from common import middleware, message_protocol
from common.utils import filter_common
from common.utils.coordinator import coordinator_b
from common.utils.ids import separate_message_id
from common.utils.event_logger import EventLogger
from datetime import datetime
from common.utils.health import Health

FIELDS_RES_QUERY_1 = {
    "date_modified",
    "url",
}

FIELDS_QUERY_2 = {
    "image",
    "name",
    "url",
}

BIOGRAPHY_SECTION_NAMES = ['biographie', 'biography']

class GeneralFilter:
    def __init__(self):
        self.config = Config()
        self.input_queue_query_1_2 = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, self.config.INPUT_QUEUE_QUERY_1_2
        )
        self.output_queue_results = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, self.config.OUTPUT_QUEUE_RESULTS
        )
        self.output_queue_downloader = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, self.config.OUTPUT_QUEUE_DOWNLOADER
        )
        # RECUPERACION
        # self.total_messages_processed_by_client = {}
        # self.total_messages_sent_to_downloader_by_client = {}

        self.lock = threading.Lock()
        
        self.coordinator = coordinator_b.CoordinatorB(
            self_key=self.config.SELF_KEY,
            participant_keys=self.config.ALL_KEYS,
            on_final=self._on_final,
            mom_host=self.config.MOM_HOST,
            name_exchange="general_filter_coordinator",
            get_local_count_message_recv=self._get_local_count_message_recv,
            get_local_count_message_send=self._get_local_count_message_send,
            release_resources=self._release_resources,
            mode=coordinator_b.CoordinatorMode.FINAL_EOF
        )

        self.event_logger = EventLogger(
            f"logs/general_filter_{self.config.ID}.log"
        )

        self.health = Health(ping_port=9200, host_health=self.config.SELF_KEY, name=self.config.SELF_KEY)
        self.health.start()
        
    def _filter_date_modified_2020(self, batch):
        filtrados = []

        for item in batch:
            fecha = item.get("date_modified")

            if not fecha:
                continue

            try:
                fecha = datetime.strptime(
                    fecha, "%Y-%m-%d %H:%M:%S"
                )
            except (ValueError, TypeError):
                continue

            if fecha.year <= 2020:
                filtrados.append(item)

        return filtrados

    def _filter_english_language(self, batch):
        return [
            item for item in batch
            if item.get("in_language") is not None and item.get("in_language") == "en"
        ]

    def _filter_biographies(self, batch):
        filtered_batch = []

        for item in batch:
            sections = item.get("sections", [])

            if isinstance(sections, str):
                sections = json.loads(sections)

            has_biography = any(
                section.get("type") == "section"
                and section.get("name", "").lower() in BIOGRAPHY_SECTION_NAMES
                for section in sections
            )

            if has_biography:
                filtered_batch.append(item)

        return filtered_batch

    # RECUPERACION
    # def _send_res_query_1(self, msg_id, filtered_2020):
    #     filtered_english = self._filter_english_language(filtered_2020)
    #     filtered_fields_res_query_1 = filter_common.filter_fields(filtered_english, FIELDS_RES_QUERY_1)
    #     if len(filtered_fields_res_query_1) > 0:
    #         self.output_queue_results.send(
    #             message_protocol.internal.serialize_results_query_1(
    #                 [msg_id, filtered_fields_res_query_1]
    #             )
    #         )

    def _send_res_query_1(self, client_id, msg_id, filtered_2020):
        client_id = str(client_id)

        # Si ya completamos esta etapa, no volvemos a enviar.
        if self.event_logger.has_event("SENT_Q1", msg_id, client_id):
            return

        filtered_english = self._filter_english_language(filtered_2020)
        filtered_fields_res_query_1 = filter_common.filter_fields(filtered_english, FIELDS_RES_QUERY_1)
        if len(filtered_fields_res_query_1) > 0:
            self.output_queue_results.send(
                message_protocol.internal.serialize_results_query_1(
                    [msg_id, filtered_fields_res_query_1]
                )
            )

        self.event_logger.log("SENT_Q1", msg_id, client_id)

    # RECUPERACION
    # def _send_dowloader(self,client_id, msg_id, filtered_2020):
    #     filtered_biographies = self._filter_biographies(filtered_2020)
    #     filtered_fields_query_2 = filter_common.filter_fields(filtered_biographies, FIELDS_QUERY_2)
    #     # if len(filtered_fields_query_2) > 0:
    #     self.output_queue_downloader.send(
    #         message_protocol.internal.serialize_batch(
    #             [msg_id, filtered_fields_query_2]
    #         )
    #     )
    #     # self._sum_total_messages_sent_to_downloader(client_id)

    
    def _send_dowloader(self, client_id, msg_id, filtered_2020):
        client_id = str(client_id)

        if self.event_logger.has_event("SENT_Q2", msg_id, client_id):
            return

        filtered_biographies = self._filter_biographies(filtered_2020)
        filtered_fields_query_2 = filter_common.filter_fields(filtered_biographies, FIELDS_QUERY_2)
        self.output_queue_downloader.send(
            message_protocol.internal.serialize_batch(
                [msg_id, filtered_fields_query_2]
            )
        )

        self.event_logger.log("SENT_Q2", msg_id, client_id)


    # RECUPERACION
    # def _process_data(self, msg_id, batch):
    #     client_id, _ = separate_message_id(msg_id)
    #     filtered_2020 = self._filter_date_modified_2020(batch)

    #     self._send_res_query_1(msg_id, filtered_2020)
    #     self._send_dowloader(client_id, msg_id, filtered_2020)
    #     self._sum_total_messages_processed(client_id)
    #     # aca tendriamos que persistir el total_messages_processed_by_client y total_messages_sent_to_downloader_by_client 
    #     # en un archivo para que si cae el general filter no se pierda la cuenta de los mensajes procesados y enviados al downloader
    
    def _process_data(self, msg_id, batch):
        client_id, *_ = separate_message_id(msg_id)
        client_id = str(client_id)

        self.event_logger.log("RECEIVED", msg_id, client_id)

        filtered_2020 = self._filter_date_modified_2020(batch)

        self._send_res_query_1(client_id, msg_id, filtered_2020)
        self._send_dowloader(client_id, msg_id, filtered_2020)

    # RECUPERACION
    # def _process_eof(self, client_id, total_messages):
    #     logging.info(f"Received EOF from client {client_id}. Total messages processed: {total_messages}")
    #     self.total_messages_sent_to_downloader_by_client[client_id] = total_messages
    #     self.coordinator.begin(client_id, total_messages)

    def _process_eof(self, client_id, total_messages):
        client_id = str(client_id)
        total_messages = int(total_messages)

        logging.info("GeneralFilter %s received EOF for client %s (%s batches)", self.config.ID, client_id, total_messages)

        self.event_logger.log("EOF", client_id, total_messages)

        self.coordinator.begin(client_id, total_messages)

    def process_data_message(self, message, ack, nack):
        command, payload = message_protocol.internal.deserialize(message)

        if command == message_protocol.internal.constants.InternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif command == message_protocol.internal.constants.InternalCommand.CMD_EOF:
            self._process_eof(*payload)
        
        
        ack()

    def _sum_total_messages_processed(self, client_id):
        with self.lock:
            self.total_messages_processed_by_client[client_id] = self.total_messages_processed_by_client.get(client_id, 0) + 1

    def _sum_total_messages_sent_to_downloader(self, client_id):
        with self.lock:
            self.total_messages_sent_to_downloader_by_client[client_id] = self.total_messages_sent_to_downloader_by_client.get(client_id, 0) + 1

    # def _get_local_count_message_recv(self, client_id):
    #     with self.lock:
    #         return self.total_messages_processed_by_client.get(client_id, 0)

    def _get_local_count_message_recv(self, client_id):
        client_id = str(client_id)

        events = self.event_logger.get_events("RECEIVED")

        return sum(
            1
            for _, logged_client_id in events
            if logged_client_id == client_id
        )

    # def _get_local_count_message_send(self, client_id):
    #     with self.lock:
    #         return self.total_messages_sent_to_downloader_by_client.get(client_id, 0)

    def _get_local_count_message_send(self, client_id):
        client_id = str(client_id)

        events = self.event_logger.get_events("EOF")

        for logged_client_id, total_messages in events:
            if logged_client_id == client_id:
                return int(total_messages)

        return 0

    def _release_resources(self, client_id):
        logging.debug("General Filter %s: Releasing resources for client %s.", self.config.ID, client_id)
        # self.total_messages_processed_by_client.pop(client_id, None)
        # self.total_messages_sent_to_downloader_by_client.pop(client_id, None)

    def _on_final(self, client_id):
        total_messages_send = self._get_local_count_message_send(client_id)

        logging.info("Sending final EOF for client %s. Total messages sent to downloader: %s", client_id, total_messages_send)

        # self._release_resources(client_id)
        self.output_queue_results.send(message_protocol.internal.serialize_end_q1(client_id))
        self.output_queue_downloader.send(message_protocol.internal.serialize_eof([client_id, total_messages_send]))

    # RECUPERACION
    # def _on_final(self, client_id):
    #     total_messages_send = self._get_local_count_message_send(client_id)
    #     self._release_resources(client_id)
    #     self.output_queue_results.send(message_protocol.internal.serialize_end_q1(client_id))
    #     logging.info(f"General Filter {self.config.ID}: Final coordination for client {client_id}. Total messages sent to downloader: {total_messages_send}")
    #     self.output_queue_downloader.send(message_protocol.internal.serialize_eof([client_id, total_messages_send]))


    def _resume_pending_eofs(self):
        for client_id, total_messages in self.event_logger.get_events("EOF"):
            logging.info("Resuming EOF coordination for client %s", client_id)
            self.coordinator.begin(client_id, int(total_messages))

    def start(self):
        logging.info("GeneralFilter %s started", self.config.ID)
        thread_coordination = threading.Thread(target=self.coordinator.start_consuming)
        thread_coordination.start()
        self._resume_pending_eofs()
        self.input_queue_query_1_2.start_consuming(self.process_data_message)
        thread_coordination.join()

    def handle_sigterm(self, signum, frame):
        logging.debug("Received SIGTERM for general filter %s. Stopping...", self.config.ID)
        self.input_queue_query_1_2.stop_consuming()
        self.coordinator.stop_consuming_threadsafe()

        #logging.debug(f"General Filter {self.config.ID} stopped.")

    def close(self):
        self.coordinator.close()
        try:
            self.input_queue_query_1_2.close()
        except Exception as e:
            logging.error("Error occurred while closing input queue: %s", e)
        try:
            self.output_queue_results.close()
        except Exception as e:
            logging.error("Error occurred while closing output queue results: %s", e)
        try:
            self.output_queue_downloader.close()
        except Exception as e:
            logging.error("Error occurred while closing output queue downloader: %s", e)
        logging.debug("General Filter %s closed all resources.", self.config.ID)

def main() -> int:
    configure_logging()

    general_filter = GeneralFilter()
    signal.signal(signal.SIGTERM, general_filter.handle_sigterm)

    try:
        general_filter.start()
    finally:
        general_filter.close()

    return 0

if __name__ == "__main__":
    main()
