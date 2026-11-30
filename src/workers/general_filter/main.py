import logging
import json
import threading
import signal

from config import Config
from common import middleware, message_protocol
from common.utils import filter_common
from common.utils.coordinator import coordinator_b
from common.utils.ids import separate_message_id
from datetime import datetime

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
        self.total_messages_processed_by_client = {}
        self.total_messages_sent_to_downloader_by_client = {}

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
            mode=coordinator_b.CoordinatorMode.QUERY_NEXT_STAGE
        )

    def _filter_date_modified_2020(self, batch):
        #ignoro el filtro para probar
        #return batch
    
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

    def _send_res_query_1(self, msg_id, filtered_2020):
        filtered_english = self._filter_english_language(filtered_2020)
        filtered_fields_res_query_1 = filter_common.filter_fields(filtered_english, FIELDS_RES_QUERY_1)
        if len(filtered_fields_res_query_1) > 0:
            self.output_queue_results.send(
                message_protocol.internal.serialize_results_query_1(
                    [msg_id, filtered_fields_res_query_1]
                )
            )

    def _send_dowloader(self,client_id, msg_id, filtered_2020):
        filtered_biographies = self._filter_biographies(filtered_2020)
        filtered_fields_query_2 = filter_common.filter_fields(filtered_biographies, FIELDS_QUERY_2)
        if len(filtered_fields_query_2) > 0:
            self.output_queue_downloader.send(
                message_protocol.internal.serialize_batch(
                    [msg_id, filtered_fields_query_2]
                )
            )
            self._sum_total_messages_sent_to_downloader(client_id)

    def _process_data(self, msg_id, batch):
        client_id, _ = separate_message_id(msg_id)
        filtered_2020 = self._filter_date_modified_2020(batch)

        self._send_res_query_1(msg_id, filtered_2020)
        self._send_dowloader(client_id, msg_id, filtered_2020)
        self._sum_total_messages_processed(client_id)
        # aca tendriamos que persistir el total_messages_processed_by_client y total_messages_sent_to_downloader_by_client 
        # en un archivo para que si cae el general filter no se pierda la cuenta de los mensajes procesados y enviados al downloader

    def _process_eof(self, client_id, total_messages):
        logging.info(f"Received EOF from client {client_id}. Total messages processed: {total_messages}")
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

    def _get_local_count_message_recv(self, client_id):
        with self.lock:
            return self.total_messages_processed_by_client.get(client_id, 0)

    def _get_local_count_message_send(self, client_id):
        with self.lock:
            return self.total_messages_sent_to_downloader_by_client.get(client_id, 0)

    def _release_resources(self, client_id):
        logging.info(f"General Filter {self.config.ID}: Releasing resources for client {client_id}.")
        self.total_messages_processed_by_client.pop(client_id, None)
        self.total_messages_sent_to_downloader_by_client.pop(client_id, None)

    def _on_final(self, client_id, total_messages_send):
        self._release_resources(client_id)
        self.output_queue_results.send(message_protocol.internal.serialize_end_q1(client_id))
        logging.info(f"General Filter {self.config.ID}: Final coordination for client {client_id}. Total messages sent to downloader: {total_messages_send}")
        self.output_queue_downloader.send(message_protocol.internal.serialize_eof([client_id, total_messages_send]))

    def start(self):
        logging.info(f"General Filter {self.config.ID} started")
        thread_coordination = threading.Thread(target=self.coordinator.start_consuming)
        thread_coordination.start()
        self.input_queue_query_1_2.start_consuming(self.process_data_message)
        thread_coordination.join()

    def handle_sigterm(self, signum, frame):
        logging.info(f"Received SIGTERM for general filter {self.config.ID}. Stopping...")
        self.input_queue_query_1_2.stop_consuming()
        self.coordinator.stop_consuming_threadsafe()

        #logging.info(f"General Filter {self.config.ID} stopped.")

    def close(self):
        self.coordinator.close()
        try:
            self.input_queue_query_1_2.close()
        except Exception as e:
            logging.error(f"Error occurred while closing input queue: {e}")
        try:
            self.output_queue_results.close()
        except Exception as e:
            logging.error(f"Error occurred while closing output queue results: {e}")
        try:
            self.output_queue_downloader.close()
        except Exception as e:
            logging.error(f"Error occurred while closing output queue downloader: {e}")
        logging.info(f"General Filter {self.config.ID} closed all resources.")

def main() -> int:
    logging.basicConfig(level=logging.INFO)

    general_filter = GeneralFilter()
    signal.signal(signal.SIGTERM, general_filter.handle_sigterm)

    try:
        general_filter.start()
    finally:
        general_filter.close()

    return 0

if __name__ == "__main__":
    main()
