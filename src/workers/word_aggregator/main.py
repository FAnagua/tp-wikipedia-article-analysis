import heapq
import logging
import os
import signal

from common import middleware, message_protocol
from common.logging_config import configure_logging
from common.utils.health import Health
from common.utils.ids import separate_message_id
from common.utils.sum_progress import SumProgress

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
SUM_AMOUNT = int(os.environ["SUM_AMOUNT"])
AGGREGATION_PREFIX = os.environ["AGGREGATION_PREFIX"]
TOP_SIZE = int(os.environ["TOP_SIZE"])


class WordsAggregator:
    def __init__(self):
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{ID}"],
            queue_name=f"{AGGREGATION_PREFIX}_{ID}",
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
        self.progress = SumProgress(ID, SUM_AMOUNT, stage="aggregation")
        self.health = Health(ping_port=int(os.environ["PING_PORT"]), host_health=f"aggregation_{ID}", name=f"aggregation_{ID}")
        self.health.start()

        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)

    def _signal_handler(self, signum, frame):
        self.input_exchange.stop_consuming_threadsafe()

    def _process_data(self, message_id, words_batch):
        client_id = separate_message_id(message_id)[0]
        self.progress.add_batch(client_id, message_id, dict(words_batch))
        self._finish_ready(client_id)

    def _process_eof(self, client_id, source_id, total_batches):
        source_id = int(source_id)
        total_batches = int(total_batches)
        if not 0 <= source_id < SUM_AMOUNT or total_batches < 0:
            raise ValueError("Invalid Q4 sum EOF")
        self.progress.expect_source(client_id, source_id, total_batches)
        self._finish_ready(client_id)

    def _finish_ready(self, client_id):
        if not self.progress.ready(client_id):
            return

        state = self.progress.clients[client_id]
        if 0 not in state["sent"]:
            word_top = heapq.nlargest(TOP_SIZE, state["words"].items(), key=lambda item: item[1])
            self.output_queue.send(
                message_protocol.internal.serialize_results_query_4([client_id, word_top])
            )
            self.progress.record_sent(client_id, 0)

        if not state["eof_sent"]:
            self.output_queue.send(message_protocol.internal.serialize_end_q4(client_id))
            self.progress.record_eof_sent(client_id)

        self.progress.close_client(client_id)
        logging.info("WordAggregator %s finished client %s", ID, client_id)

    def process_data_messsage(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)
        if cmd == message_protocol.constants.InternalCommand.CMD_BATCH:
            self._process_data(*payload)
        elif cmd == message_protocol.constants.InternalCommand.CMD_EOF:
            self._process_eof(*payload)
        ack()

    def start(self):
        logging.info("WordAggregator %s started", ID)
        try:
            for client_id in list(self.progress.clients):
                self._finish_ready(client_id)
            self.input_exchange.start_consuming(self.process_data_messsage)
        finally:
            self.input_exchange.close()
            self.output_queue.close()
            self.health.close()


def main():
    configure_logging()
    WordsAggregator().start()
    return 0


if __name__ == "__main__":
    main()
