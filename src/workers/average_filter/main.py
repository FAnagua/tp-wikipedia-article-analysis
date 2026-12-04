import os
import logging
import signal
from common import middleware, message_protocol
from common.logging_config import configure_logging
from common.utils.q5_state import Q5State
from common.utils.health import Health

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
TOTAL_WORD_SUM_AMOUNT = int(os.environ["TOTAL_WORD_SUM_AMOUNT"])
BATCH_SIZE = int(os.environ["BATCH_SIZE"])


class AverageFilter:
    def __init__(self):
        self.state = Q5State("average_filter", ID)
        self.input = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, f"{INPUT_QUEUE}_{ID}")
        self.output = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
        self.health = Health(int(os.environ["PING_PORT"]), f"average_filter_{ID}", f"average_filter_{ID}")

    def advance(self, client):
        state = self.state.get(client)
        if state["closed"] or state["average"] is None:
            return
        words, articles, expected = state["average"]
        if len(expected) != TOTAL_WORD_SUM_AMOUNT:
            raise ValueError("Invalid Q5 average source counts")
        fragments = 0
        for msg_id, data in state["batches"].items():
            source, candidates = data
            selected = [[url, count] for url, count in candidates if count * articles > words] if articles else [[url, count] for url, count in candidates if count > 0]
            for index, start in enumerate(range(0, len(selected), BATCH_SIZE)):
                marker = f"result:{msg_id}:{index}"
                fragments += 1
                if marker not in state["sent"]:
                    self.output.send(message_protocol.internal.serialize_results_query_5([client, ID, msg_id, index, selected[start:start + BATCH_SIZE]]))
                    self.state.record(client, "sent", marker)
        for source, count in enumerate(expected):
            actual = sum(data[0] == source for data in state["batches"].values())
            if actual > count:
                raise ValueError("Too many Q5 candidates")
            if actual != count:
                return
        if "end" not in state["sent"]:
            self.output.send(message_protocol.internal.serialize_end_q5([client, ID, fragments]))
            self.state.record(client, "sent", "end")
            self.state.record(client, "closed", "")

    def consume(self, message, ack, nack):
        cmd, payload = message_protocol.internal.deserialize(message)
        if cmd == message_protocol.constants.InternalCommand.CMD_BATCH:
            msg_id, source, candidates = payload
            client = msg_id.rsplit(":", 1)[0]
            self.state.record(client, "batch", [msg_id, [source, candidates]])
        elif cmd == message_protocol.constants.InternalCommand.CMD_AVERAGE:
            client, words, articles, expected = payload
            self.state.record(client, "average", [words, articles, expected])
        else:
            raise ValueError("Unknown Q5 filter command")
        self.advance(client)
        ack()

    def start(self):
        self.health.start()
        logging.info("AverageFilter %s started", ID)
        signal.signal(signal.SIGTERM, lambda *_: self.input.stop_consuming())
        try:
            for client in list(self.state.clients):
                self.advance(client)
            self.input.start_consuming(self.consume)
        finally:
            self.input.close()
            self.output.close()
            self.health.close()


def main():
    configure_logging()
    average_filter = AverageFilter()
    average_filter.start()
    return 0


if __name__ == "__main__":
    main()

