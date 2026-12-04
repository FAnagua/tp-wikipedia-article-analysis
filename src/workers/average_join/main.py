import os
import logging
import signal

from common.logging_config import configure_logging
from common.utils.q5_state import Q5State
from common import middleware, message_protocol
from common.utils.health import Health

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
AVERAGE_JOIN_PREFIX = os.environ["AVERAGE_JOIN_PREFIX"]
TOTAL_WORD_SUM_AMOUNT = int(os.environ["TOTAL_WORD_SUM_AMOUNT"])
AVERAGE_FILTER_AMOUNT = int(os.environ["AVERAGE_FILTER_AMOUNT"])

class AverageJoin:
    def __init__(self):
        self.state = Q5State("average_join", ID)
        self.input = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, f"{AVERAGE_JOIN_PREFIX}_{ID}")
        self.filters = [middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, f"{OUTPUT_QUEUE}_{i}") for i in range(AVERAGE_FILTER_AMOUNT)]
        self.health = Health(int(os.environ["PING_PORT"]), f"average_join_{ID}", f"average_join_{ID}")

    def advance(self, client):
        state = self.state.get(client)
        if state["closed"] or len(state["sources"]) != TOTAL_WORD_SUM_AMOUNT:
            return
        for source, data in state["sources"].items():
            count, destinations = data
            if len(destinations) != AVERAGE_FILTER_AMOUNT or sum(destinations) != count:
                raise ValueError("Invalid Q5 destination counts")
            actual = sum(batch[0] == int(source) for batch in state["batches"].values())
            if actual > count:
                raise ValueError("Too many Q5 historical batches")
            if actual != count:
                return
        words = sum(batch[1] for batch in state["batches"].values())
        articles = sum(batch[2] for batch in state["batches"].values())
        logging.info("Client %s - Average words per abstract (<= 2020): %.2f", client, words / articles if articles else 0)
        for index, queue in enumerate(self.filters):
            marker = f"average:{index}"
            if marker not in state["sent"]:
                expected = [state["sources"][str(source)][1][index] for source in range(TOTAL_WORD_SUM_AMOUNT)]
                queue.send(message_protocol.internal.serialize_average_broadcast([client, words, articles, expected]))
                self.state.record(client, "sent", marker)
        self.state.record(client, "closed", "")

    def consume(self, message, ack, nack):
        logging.debug("Received message for processing: %s", message)
        cmd, payload = message_protocol.internal.deserialize(message)
        if cmd == message_protocol.constants.InternalCommand.CMD_BATCH:
            msg_id, source, words, articles = payload
            client = msg_id.rsplit(":", 1)[0]
            self.state.record(client, "batch", [msg_id, [source, words, articles]])
        elif cmd == message_protocol.constants.InternalCommand.CMD_EOF:
            client, source, count, destinations = payload
            logging.info("AverageJoin %s received EOF for client %s (%s batches)", ID, client, count)
            self.state.record(client, "source", [source, [count, destinations]])
        else:
            raise ValueError("Unknown Q5 join command")
        self.advance(client)
        ack()

    def start(self):
        self.health.start()
        logging.info("AverageJoin %s started", ID)

        signal.signal(signal.SIGTERM, lambda *_: self.input.stop_consuming())
        try:
            for client in list(self.state.clients):
                self.advance(client)
            self.input.start_consuming(self.consume)
        finally:
            self.input.close()
            for queue in self.filters:
                queue.close()
            self.health.close()


def main():
    configure_logging()
    average_join = AverageJoin()
    average_join.start()
    return 0


if __name__ == "__main__":
    main()
