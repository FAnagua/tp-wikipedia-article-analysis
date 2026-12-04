import os
import logging
import requests
import time
import signal

from config import Config
from common.logging_config import configure_logging
from common import middleware, message_protocol
from common.utils.health import Health
from common.utils.query_progress import QueryProgress
from common.utils.ids import separate_message_id, shard_message_id
class Downloader:
    def __init__(self):
        self.config = Config()
        self.input_queue_downloader = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, self.config.INPUT_QUEUE_DOWNLOADER
        )
        self.output_queue_results = middleware.MessageMiddlewareQueueRabbitMQ(
            self.config.MOM_HOST, self.config.OUTPUT_QUEUE_RESULTS
        )
        self.progress = QueryProgress("downloader")
        self.health = Health(ping_port=int(os.environ["PING_PORT"]), host_health=self.config.SELF_KEY, name=self.config.SELF_KEY)
        self.health.start()

    def _download(self, url):
        if not url:
            logging.warning("No URL found.")
            return b""

        try:
            response = requests.get(
                url,
                headers=self.config.HEADERS,
                timeout=self.config.TIMEOUT
            )
            response.raise_for_status()
            return response.content

        except requests.RequestException as e:
            logging.error(f"Error downloading {url}: {e}")
            return b""

        finally:
            time.sleep(1)  # Small delay to avoid overwhelming the server

    def _process_batch(self, msg_id, batch):
        client_id, root_id = separate_message_id(msg_id)
        if not self.progress.has(client_id, "batch", msg_id):
            for index, item in enumerate(batch):
                image_id = shard_message_id(client_id, root_id, index)
                if self.progress.has(client_id, "image", image_id):
                    continue
                row = dict(item, image=self._download(item.get("image")))
                self.output_queue_results.send(
                    message_protocol.internal.serialize_results_query_2(image_id, [row])
                )
                self.progress.record(client_id, "image", image_id)
            self.progress.record(client_id, "batch", msg_id)
        self._finish_ready(client_id)

    def _send_end_q2(self, client, total):
        self.output_queue_results.send(message_protocol.internal.serialize_end_q2(client, self.config.ID))

    def _finish_ready(self, client=None):
        self.progress.finish_ready(client, [("end_q2", self._send_end_q2)], self.config.GENERAL_FILTER_AMOUNT)

    def process_message(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)
        if cmd == message_protocol.constants.InternalCommand.CMD_BATCH:
            self._process_batch(*payload)
        elif cmd == message_protocol.constants.InternalCommand.CMD_EOF:
            client, source, total = payload
            self.progress.expect_source(client, source, total)
            self._finish_ready(client)
        ack()

    def start(self):
        self._finish_ready()
        self.input_queue_downloader.start_consuming(self.process_message)

    def handle_sigterm(self, signum, frame):
        self.input_queue_downloader.stop_consuming_threadsafe()

    def close(self):
        self.health.close()
        self.input_queue_downloader.close()
        self.output_queue_results.close()

def main() -> int:
    configure_logging()

    downloader = Downloader()
    signal.signal(signal.SIGTERM, downloader.handle_sigterm)

    try:
        downloader.start()
    finally:
        downloader.close()

    return 0

if __name__ == "__main__":
    main()
