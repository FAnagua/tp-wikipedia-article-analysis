import logging
import json

from config import Config
from common import middleware, message_protocol
from common.utils import filter_common 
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

    def _send_res_query_1(self, client_id, filtered_2020):
        filtered_english = self._filter_english_language(filtered_2020)
        filtered_fields_res_query_1 = filter_common.filter_fields(filtered_english, FIELDS_RES_QUERY_1)
        if len(filtered_fields_res_query_1) > 0:
            self.output_queue_results.send(
                message_protocol.internal.serialize_results_query_1(
                    [client_id, filtered_fields_res_query_1]
                )
            )

    def _send_dowloader(self, client_id, filtered_2020):
        filtered_biographies = self._filter_biographies(filtered_2020)
        filtered_fields_query_2 = filter_common.filter_fields(filtered_biographies, FIELDS_QUERY_2)
        if len(filtered_fields_query_2) > 0:
            self.output_queue_downloader.send(
                message_protocol.internal.serialize_batch(
                    [client_id, filtered_fields_query_2]
                )
            )

    def _process_data(self, client_id, batch):
        filtered_2020 = self._filter_date_modified_2020(batch)

        self._send_res_query_1(client_id, filtered_2020)
        self._send_dowloader(client_id, filtered_2020)

    def _process_eof(self, client_id, total_messages):
        logging.info(f"Received EOF from client {client_id}. Total messages processed: {total_messages}")
        if self.config.GENERAL_FILTER_AMMOUNT == 1:
            self.output_queue_results.send(message_protocol.internal.serialize_end_q1(client_id))
            # En en lugar del 100 tendria q ver el total de mensajes enviados al downloader, pero como no hay un contador de mensajes enviados al downloader, lo dejo en 100
            self.output_queue_downloader.send(message_protocol.internal.serialize_eof([client_id, 100]))
        else:
            logging.warning("Q1 completion requires EOF coordination between general filters")
        

    def process_data_message(self, message, ack, nack):
        command, payload = message_protocol.internal.deserialize(message)

        if command == message_protocol.internal.constants.InternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif command == message_protocol.internal.constants.InternalCommand.CMD_EOF:
            self._process_eof(*payload)
        
        
        ack()


        

    def start(self):
        logging.info(f"General Filter {self.config.ID} started")
        self.input_queue_query_1_2.start_consuming(self.process_data_message)

def main() -> int:
    logging.basicConfig(level=logging.INFO)

    general_filter = GeneralFilter()

    general_filter.start()

    return 0

if __name__ == "__main__":
    main()
