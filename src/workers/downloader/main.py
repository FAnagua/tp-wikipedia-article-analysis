import logging
import requests
import time
import threading
import signal

from config import Config
from common import middleware, message_protocol
from common.utils.coordinator import coordinator_b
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
        self.total_messages_processed_by_client = {}
        self.counter_lock = threading.Lock()

        self.coordinator = coordinator_b.CoordinatorB(
            self_key=self.config.SELF_KEY,
            participant_keys=self.config.ALL_KEYS,
            on_final=self._on_final,
            mom_host=self.config.MOM_HOST,
            name_exchange="downloader_coordinator",
            get_local_count_message_recv=self._get_local_count_message_recv,
            get_local_count_message_send=None,
            release_resources=self._release_resources,
            mode=coordinator_b.CoordinatorMode.FINAL_EOF
        )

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
        batch_send = 0
        for item in batch:
            url_image = item.get("image")
            content = self._download(url_image)

            item["image"] = content  # Replace the URL with the downloaded content

            if content:
                logging.info(
                    f"Downloaded content from {url_image} "
                    f"(size: {len(content)} bytes)"
                )
            else:
                logging.warning(
                    f"No content downloaded from {url_image}. Sending empty bytes."
                )

            self.output_queue_results.send(
                message_protocol.internal.serialize_results_query_2(shard_message_id(client_id, root_id, batch_send), [item])
            )
            batch_send += 1
        self._sum_total_messages_processed(client_id)

    def _process_eof(self, client_id, total_messages):
        logging.info(f"Received EOF for client {client_id}. Sending EOF to results queue.")

        self.coordinator.begin(client_id, total_messages)

    def process_message(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)

        if cmd == message_protocol.constants.InternalCommand.CMD_BATCH:
            self._process_batch(*payload)
        elif cmd == message_protocol.constants.InternalCommand.CMD_EOF:
            logging.info("Received EOF signal.")
            self._process_eof(*payload)

        ack()
    
    def _sum_total_messages_processed(self, client_id):
        with self.counter_lock:
            self.total_messages_processed_by_client[client_id] = self.total_messages_processed_by_client.get(client_id, 0) + 1

    def _get_local_count_message_recv(self, client_id):
        with self.counter_lock:
            return self.total_messages_processed_by_client.get(client_id, 0)

    def _release_resources(self, client_id):
        logging.info(f"Downloader {self.config.ID}: Releasing resources for client {client_id}.")
        self.total_messages_processed_by_client.pop(client_id, None)

    def _on_final(self, client_id):
        self._release_resources(client_id)
        self.output_queue_results.send(message_protocol.internal.serialize_end_q2(client_id))
        logging.info(f"Downloader {self.config.ID}: Final coordination for client {client_id}. Sent END Q2 to results queue.")

    def start(self):
        logging.info(f"Downloader {self.config.ID} started")
        thread_coordinator = threading.Thread(target=self.coordinator.start_consuming)
        thread_coordinator.start()
        self.input_queue_downloader.start_consuming(self.process_message)
        thread_coordinator.join()


    def handle_sigterm(self, signum, frame):
        logging.info(f"Received SIGTERM for downloader {self.config.ID}. Stopping...")
        self.input_queue_downloader.stop_consuming()
        self.coordinator.stop_consuming_threadsafe()


    def close(self):
        self.coordinator.close()
        try:
            self.input_queue_downloader.close()
        except Exception as e:
            logging.error(f"Error occurred while closing downloader {self.config.ID}: {e}")
        
        try:
            self.output_queue_results.close()
        except Exception as e:
            logging.error(f"Error occurred while closing output queue results: {e}")
        logging.info(f"Downloader {self.config.ID} closed all resources.")

def main() -> int:
    logging.basicConfig(level=logging.INFO)

    downloader = Downloader()
    signal.signal(signal.SIGTERM, downloader.handle_sigterm)

    try:
        downloader.start()
    finally:
        downloader.close()

    return 0

if __name__ == "__main__":
    main()
