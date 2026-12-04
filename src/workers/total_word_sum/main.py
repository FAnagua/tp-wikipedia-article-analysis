from datetime import datetime
import os
import logging
import signal
import zlib

from common.logging_config import configure_logging
from common import middleware, message_protocol
from common.utils.q5_state import Q5State
from common.utils.health import Health

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
AVERAGE_JOIN_PREFIX = os.environ["AVERAGE_JOIN_PREFIX"]
OUTPUT_QUEUE_2021 = os.environ["OUTPUT_QUEUE_2021"]
STOPWORDS_FILTER_AMOUNT = int(os.environ["STOPWORDS_FILTER_AMOUNT"])
AVERAGE_JOIN_AMOUNT = int(os.environ["AVERAGE_JOIN_AMOUNT"])
AVERAGE_FILTER_AMOUNT = int(os.environ["AVERAGE_FILTER_AMOUNT"])


class TotalWordSum:
    def __init__(self):
        self.state = Q5State("total_word_sum", ID)
        self.input = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, f"{INPUT_QUEUE}_{ID}")
        self.joins = [middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, f"{AVERAGE_JOIN_PREFIX}_{i}") for i in range(AVERAGE_JOIN_AMOUNT)]
        self.filters = [middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, f"{OUTPUT_QUEUE_2021}_{i}") for i in range(AVERAGE_FILTER_AMOUNT)]
        self.health = Health(int(os.environ["PING_PORT"]), f"total_word_sum_{ID}", f"total_word_sum_{ID}")

    def advance(self, client):
        state = self.state.get(client)
        if state["closed"]:
            return
        join = self.joins[zlib.crc32(client.encode()) % AVERAGE_JOIN_AMOUNT]
        for msg_id, data in state["batches"].items():
            source, words, articles, candidates = data
            historical = f"h:{msg_id}"
            if historical not in state["sent"]:
                join.send(message_protocol.internal.serialize_batch([msg_id, ID, words, articles]))
                self.state.record(client, "sent", historical)
            recent = f"c:{msg_id}"
            if recent not in state["sent"]:
                index = int(msg_id.rsplit(":", 1)[1]) % AVERAGE_FILTER_AMOUNT
                self.filters[index].send(message_protocol.internal.serialize_batch([msg_id, ID, candidates]))
                self.state.record(client, "sent", recent)
        if len(state["sources"]) != STOPWORDS_FILTER_AMOUNT:
            return
        for source, count in state["sources"].items():
            actual = sum(data[0] == int(source) for data in state["batches"].values())
            if actual > count:
                raise ValueError(f"Too many Q5 batches from stopwords {source}")
            if actual != count:
                return
        if "eof" not in state["sent"]:
            counts = [0] * AVERAGE_FILTER_AMOUNT
            for msg_id in state["batches"]:
                counts[int(msg_id.rsplit(":", 1)[1]) % AVERAGE_FILTER_AMOUNT] += 1
            join.send(message_protocol.internal.serialize_eof([client, ID, len(state["batches"]), counts]))
            self.state.record(client, "sent", "eof")
            self.state.record(client, "closed", "")

    def consume(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)
        if cmd == message_protocol.constants.InternalCommand.CMD_BATCH:
            msg_id, rows = payload
            client = msg_id.rsplit(":", 1)[0]
            source = (int(msg_id.rsplit(":", 1)[1]) - 1) % STOPWORDS_FILTER_AMOUNT
            historical = [len(row.get("abstract", "").split()) for row in rows
                          if datetime.strptime(row["date_modified"], "%Y-%m-%d %H:%M:%S").year <= 2020
                          and row.get("abstract_present", True)]
            candidates = [[row["url"], len(row.get("abstract", "").split())] for row in rows if datetime.strptime(row["date_modified"], "%Y-%m-%d %H:%M:%S").year > 2020]
            self.state.record(client, "batch", [msg_id, [source, sum(historical), len(historical), candidates]])
        elif cmd == message_protocol.constants.InternalCommand.CMD_EOF:
            client, source, count = payload
            logging.info("TotalWordSum %s received EOF for client %s (%s batches)", ID, client, count)
            self.state.record(client, "source", [source, count])
        else:
            raise ValueError("Unknown Q5 sum command")
        self.advance(client)
        ack()

    def start(self):
        self.health.start()
        logging.info("TotalWordSum %s started", ID)
        signal.signal(signal.SIGTERM, lambda *_: self.input.stop_consuming())
        try:
            for client in list(self.state.clients):
                self.advance(client)
            self.input.start_consuming(self.consume)
        finally:
            self.input.close()
            for queue in self.joins + self.filters:
                queue.close()
            self.health.close()


def main():
    configure_logging()
    total_word_sum = TotalWordSum()
    total_word_sum.start()
    return 0


if __name__ == "__main__":
    main()

