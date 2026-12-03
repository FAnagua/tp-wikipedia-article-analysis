import os
import logging
import socket
import signal
import multiprocessing
from contextlib import ExitStack
import message_handler
from common.logging_config import configure_logging
from common import middleware, message_protocol
from common.utils.ids import separate_message_id, shard_message_id

SERVER_HOST = os.environ["SERVER_HOST"]
SERVER_PORT = int(os.environ["SERVER_PORT"])

MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE_QUERY_1_2 = os.environ["OUTPUT_QUEUE_QUERY_1_2"]
GENERAL_FILTER_AMOUNT = int(os.environ["GENERAL_FILTER_AMOUNT"])
DOWNLOADER_AMOUNT = int(os.environ["DOWNLOADER_AMOUNT"])
OUTPUT_QUEUE_QUERY_3_4_5 = os.environ["OUTPUT_QUEUE_QUERY_3_4_5"]
STOPWORDS_FILTER_AMOUNT = int(os.environ["STOPWORDS_FILTER_AMOUNT"])
WORD_REDUCER_AMOUNT = int(os.environ["WORD_REDUCER_AMOUNT"])
AVERAGE_FILTER_AMOUNT = int(os.environ["AVERAGE_FILTER_AMOUNT"])


# Un thread recibe las respuestas y con un lock escribe en el socket del cliente, ver si este modelo está ok

def handle_client_request(client_socket, message_handler_intence: message_handler.MessageHandler, write_lock, client_dict):
    output_queue_query_1_2 = [middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, f"{OUTPUT_QUEUE_QUERY_1_2}_{i}") for i in range(GENERAL_FILTER_AMOUNT)]
    counts = [0] * GENERAL_FILTER_AMOUNT
    output_queue_query_3_4_5 = [middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, f"{OUTPUT_QUEUE_QUERY_3_4_5}_{i}") for i in range(STOPWORDS_FILTER_AMOUNT)]
    stopwords_counts = [0] * STOPWORDS_FILTER_AMOUNT

    try:
        while True:
            command, payload = message_protocol.external.recv_msg(client_socket)

            if command == message_protocol.external.constants.ExternalCommand.CMD_BATCH:

                output_query_1_2, output_query_3_4_5 = message_handler_intence.serialize_queries(payload)

                index = (message_handler_intence.total_count_messages - 1) % GENERAL_FILTER_AMOUNT
                output_queue_query_1_2[index].send(output_query_1_2)
                counts[index] += 1

                index = (message_handler_intence.total_count_messages - 1) % STOPWORDS_FILTER_AMOUNT
                output_queue_query_3_4_5[index].send(output_query_3_4_5)
                stopwords_counts[index] += 1

                with write_lock:
                    message_protocol.external.send_msg(
                        client_socket, message_protocol.constants.ExternalCommand.CMD_ACK
                    )
            elif command == message_protocol.constants.ExternalCommand.CMD_EOF:
                for index, queue in enumerate(output_queue_query_1_2):
                    queue.send(message_protocol.internal.serialize_eof([message_handler_intence.client_id, counts[index]]))
                for index, queue in enumerate(output_queue_query_3_4_5):
                    queue.send(message_protocol.internal.serialize_eof([message_handler_intence.client_id, stopwords_counts[index]]))
                with write_lock:
                    message_protocol.external.send_msg(
                        client_socket, message_protocol.constants.ExternalCommand.CMD_ACK
                    )
                return
    except socket.error:
        logging.error("The connection with client %s was lost", message_handler_intence.client_id)
        client_dict.pop(message_handler_intence.client_id, None)
    except Exception:
        logging.exception("Failed to process input for client %s", message_handler_intence.client_id)
        client_dict.pop(message_handler_intence.client_id, None)
    finally:
        for queue in output_queue_query_1_2:
            queue.close()
        for queue in output_queue_query_3_4_5:
            queue.close()

def handle_client_response(client_dict):
    input_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)

    closed = {1: {}, 2: {}, 3: {}}
    forwarded_results = {1: set(), 2: set(), 4: set(), 3: set()}
    q5_results = {}
    q5_ends = {}
    q5_closed = set()

    def _consume_result(message, ack, nack):
        pending_close = None
        pending_result = None
        try:
            command, payload = message_protocol.internal.deserialize(message)
            logging.info(
                "Respuesta recibida del MOM: command=%s payload=%s",
                command, payload,
            )
            if command in (message_protocol.constants.InternalCommand.CMD_RESULTS_QUERY_5,
                           message_protocol.constants.InternalCommand.CMD_END_Q5):
                client_id, filter_id = payload[:2]
                if not isinstance(client_id, str) or not isinstance(filter_id, int) or not 0 <= filter_id < AVERAGE_FILTER_AMOUNT:
                    raise ValueError("Invalid Q5 client or filter")
                if client_id in q5_closed:
                    ack()
                    return
                connection = client_dict.get(client_id)
                if connection is None:
                    ack()
                    return
                _, client_socket, write_lock = connection
                try:
                    if command == message_protocol.constants.InternalCommand.CMD_RESULTS_QUERY_5:
                        _, _, msg_id, fragment, results = payload
                        if not isinstance(msg_id, str) or not msg_id.startswith(client_id + ":") or not isinstance(fragment, int) or fragment < 0:
                            raise ValueError("Invalid Q5 fragment")
                        key = (filter_id, msg_id, fragment)
                        seen = q5_results.setdefault(client_id, set())
                        if key not in seen:
                            with write_lock:
                                message_protocol.external.send_msg(client_socket, message_protocol.constants.ExternalCommand.CMD_RESULTS_QUERY_5, results)
                            logging.info("Forwarding results Q5 for client %s: %s", client_id, results)
                            seen.add(key)
                    else:
                        _, _, count = payload
                        if not isinstance(count, int) or count < 0:
                            raise ValueError("Invalid Q5 result count")
                        previous = q5_ends.setdefault(client_id, {}).setdefault(filter_id, count)
                        if previous != count:
                            raise ValueError("Conflicting Q5 END")
                    endings = q5_ends.get(client_id, {})
                    if len(endings) == AVERAGE_FILTER_AMOUNT and all(
                        sum(item[0] == index for item in q5_results.get(client_id, set())) == count
                        for index, count in endings.items()
                    ):
                        with write_lock:
                            message_protocol.external.send_msg(client_socket, message_protocol.constants.ExternalCommand.CMD_END_Q5)
                        q5_closed.add(client_id)
                except socket.error:
                    logging.exception("Could not send Q5 result to client %s", client_id)
                    client_dict.pop(client_id, None)
                finally:
                    client_socket.close()
                ack()
                return
            if command == message_protocol.constants.InternalCommand.CMD_RESULTS_QUERY_1:
                msg_id, results = payload
                client_id, _ = separate_message_id(msg_id)
                external_command = message_protocol.constants.ExternalCommand.CMD_RESULTS_QUERY_1
                pending_result = (1, msg_id)
                args = (results,)
            elif command == message_protocol.constants.InternalCommand.CMD_END_Q1:
                client_id, worker_id = payload
                completed = closed[1].setdefault(client_id, set())
                if worker_id in completed:
                    ack()
                    return
                if len(completed) + 1 < GENERAL_FILTER_AMOUNT:
                    completed.add(worker_id)
                    ack()
                    return
                pending_close = (completed, worker_id)
                external_command = message_protocol.constants.ExternalCommand.CMD_END_Q1
                args = ()
            elif command == message_protocol.constants.InternalCommand.CMD_RESULTS_QUERY_2:
                msg_id, results = payload
                client_id, _, _ = separate_message_id(msg_id)
                external_command = message_protocol.constants.ExternalCommand.CMD_RESULTS_QUERY_2
                logging.debug("Forwarding results Q2 for client %s: %s", client_id, results)
                pending_result = (2, msg_id)
                args = (results,)
            elif command == message_protocol.constants.InternalCommand.CMD_END_Q2:
                client_id, worker_id = payload
                completed = closed[2].setdefault(client_id, set())
                if worker_id in completed:
                    ack()
                    return
                if len(completed) + 1 < DOWNLOADER_AMOUNT:
                    completed.add(worker_id)
                    ack()
                    return
                pending_close = (completed, worker_id)
                external_command = message_protocol.constants.ExternalCommand.CMD_END_Q2
                args = ()
            elif command == message_protocol.constants.InternalCommand.CMD_RESULTS_QUERY_4:
                client_id, top = payload
                external_command = message_protocol.constants.ExternalCommand.CMD_RESULTS_QUERY_4
                pending_result = (4, client_id)
                args = (top,)
            elif command == message_protocol.constants.InternalCommand.CMD_END_Q4:
                client_id, = payload
                external_command = message_protocol.constants.ExternalCommand.CMD_END_Q4
                args = ()
            elif command == message_protocol.constants.InternalCommand.CMD_RESULTS_QUERY_3:
                client_id, results = payload
                external_command = message_protocol.constants.ExternalCommand.CMD_RESULTS_QUERY_3
                logging.info("Forwarding results Q3 for client %s: %s", client_id, results)
                pending_result = (3, (client_id, tuple(results)))
                args = (results,)
            elif command == message_protocol.constants.InternalCommand.CMD_END_Q3:
                client_id, worker_id = payload
                completed = closed[3].setdefault(client_id, set())
                if worker_id in completed:
                    ack()
                    return
                if len(completed) + 1 < WORD_REDUCER_AMOUNT:
                    completed.add(worker_id)
                    ack()
                    return
                pending_close = (completed, worker_id)
                external_command = message_protocol.constants.ExternalCommand.CMD_END_Q3
                args = ()
            else:
                raise ValueError("Unsupported result command")
            if not isinstance(client_id, str):
                raise ValueError("Expected a string client_id")
            if pending_result is not None:
                query, result_id = pending_result
                if result_id in forwarded_results[query]:
                    ack()
                    return
        except (ValueError, TypeError, KeyError, UnicodeError):
            # El mensaje es invalido, se descarta
            logging.exception("Discarding invalid result message")
            ack()
            return

        connection = client_dict.get(client_id)
        if connection is None:
            logging.warning("Discarding result for disconnected client %s", client_id)
            ack()
            return

        _, client_socket, write_lock = connection
        try:
            with write_lock:
                message_protocol.external.send_msg(
                    client_socket,
                    external_command,
                    *args,
                )
        except socket.error:
            logging.exception("Could not send result to client %s", client_id)
            client_dict.pop(client_id, None)
            ack()
        except Exception:
            logging.exception("Failed to forward result for client %s", client_id)
            nack()
            input_queue.stop_consuming()
        else:
            if pending_result is not None:
                query, result_id = pending_result
                forwarded_results[query].add(result_id)
            if pending_close is not None:
                completed, worker_id = pending_close
                completed.add(worker_id)
            ack()
        finally:
            client_socket.close()

    try:
        input_queue.start_consuming(_consume_result)
    finally:
        input_queue.close()


def handle_sigterm(server_socket, client_dict, sigterm_received):
    sigterm_received.value = 1
    try:
        server_socket.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    for _, client_socket, _ in client_dict.values():
        try:
            client_socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        finally:
            client_socket.close()


def main():
    configure_logging()
    
    with multiprocessing.Manager() as manager, ExitStack() as cleanup:
        client_dict = manager.dict()
        sigterm_received = manager.Value("c_short", 0)
        with multiprocessing.Pool(processes=os.process_cpu_count()) as processes_pool:
            response_process = multiprocessing.Process(target=handle_client_response, args=(client_dict,))
            response_process.start()
            cleanup.callback(response_process.join)
            cleanup.callback(response_process.terminate)

            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
                logging.info("Listening to connections")
                # logging.info(f"Starting server on {SERVER_HOST}:{SERVER_PORT}")
                server_socket.bind((SERVER_HOST, SERVER_PORT))
                server_socket.listen()
                signal.signal(
                    signal.SIGTERM,
                    lambda signum, frame: handle_sigterm(
                        server_socket, client_dict, sigterm_received
                    ),
                )
                while True:
                    try:
                        client_socket, _ = server_socket.accept()

                        logging.info("A new client has connected")
                        message_handler_instance = message_handler.MessageHandler()
                        write_lock = manager.Lock()
                        client_dict[message_handler_instance.client_id] = (message_handler_instance, client_socket, write_lock)
                        processes_pool.apply_async(
                            handle_client_request,
                            (client_socket, message_handler_instance, write_lock, client_dict),
                        )
                    except socket.error:
                        if sigterm_received.value == 0:
                            logging.error("The connection with the client was lost")
                            return 1
                        else:
                            return 0
                    except Exception as e:
                        logging.error(e)
                        return 2
    return 0


if __name__ == "__main__":
    main()
