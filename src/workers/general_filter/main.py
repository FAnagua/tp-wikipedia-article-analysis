import os
import logging
import json
import signal

from config import Config
from common.logging_config import configure_logging
from common import middleware, message_protocol
from common.utils import filter_common
from common.utils.query_progress import QueryProgress
from common.utils.ids import separate_message_id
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
        self.output_queue_downloader = [
            middleware.MessageMiddlewareQueueRabbitMQ(
                self.config.MOM_HOST, f"{self.config.OUTPUT_QUEUE_DOWNLOADER}_{index}"
            )
            for index in range(self.config.DOWNLOADER_AMOUNT)
        ]
        self.progress = QueryProgress(self.config.GENERAL_FILTER_PREFIX)
        self.health = Health(ping_port=int(os.environ["PING_PORT"]), host_health=self.config.SELF_KEY, name=self.config.SELF_KEY)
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
            sections = item.get("sections")

            if isinstance(sections, str):
                try:
                    sections = json.loads(sections)
                except json.JSONDecodeError:
                    continue

            if not isinstance(sections, list):
                continue

            has_biography = any(
                isinstance(section, dict)
                and section.get("type") == "section"
                and isinstance(section.get("name"), str)
                and section["name"].lower() in BIOGRAPHY_SECTION_NAMES
                for section in sections
            )

            if has_biography:
                filtered_batch.append(item)

        return filtered_batch

    def _process_data(self, msg_id, batch):
        client, _ = separate_message_id(msg_id)
        if not self.progress.has(client, "batch", msg_id):
            filtered = self._filter_date_modified_2020(batch)
            if not self.progress.has(client, "q1", msg_id):
                rows = filter_common.filter_fields(
                    self._filter_english_language(filtered), FIELDS_RES_QUERY_1
                )
                if rows:
                    self.output_queue_results.send(
                        message_protocol.internal.serialize_results_query_1([msg_id, rows])
                    )
                self.progress.record(client, "q1", msg_id)

            # Si no hubo resultados en el filtro, se manda un batch vacío
            rows = filter_common.filter_fields(self._filter_biographies(filtered), FIELDS_QUERY_2)
            destination = int(msg_id.rsplit(":", 1)[1]) % self.config.DOWNLOADER_AMOUNT
            self.output_queue_downloader[destination].send(
                message_protocol.internal.serialize_batch([msg_id, rows])
            )
            self.progress.record(client, "batch", msg_id)
        self._finish_ready(client)

    def _send_end_q1(self, client, total):
        self.output_queue_results.send(message_protocol.internal.serialize_end_q1(client, self.config.ID))

    def _send_downloader_eof(self, client, total):
        for index, queue in enumerate(self.output_queue_downloader):
            count = self.progress.count_for_destination(client, index, self.config.DOWNLOADER_AMOUNT)
            queue.send(message_protocol.internal.serialize_eof([client, self.config.ID, count]))

    def _finish_ready(self, client=None):
        self.progress.finish_ready(client, [
            ("end_q1", self._send_end_q1),
            ("downloader_eof", self._send_downloader_eof),
        ])

    def process_data_message(self, message, ack, nack):
        command, payload = message_protocol.internal.deserialize(message)
        if command == message_protocol.constants.InternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif command == message_protocol.constants.InternalCommand.CMD_EOF:
            client, total = payload
            self.progress.expect(client, total)
            self._finish_ready(client)
        ack()

    def start(self):
        self._finish_ready()
        self.input_queue_query_1_2.start_consuming(self.process_data_message)

    def handle_sigterm(self, signum, frame):
        self.input_queue_query_1_2.stop_consuming_threadsafe()

    def close(self):
        self.health.close()
        self.input_queue_query_1_2.close()
        self.output_queue_results.close()
        for queue in self.output_queue_downloader:
            queue.close()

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
