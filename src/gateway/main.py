import os
import logging
import socket
import signal
import multiprocessing
import message_handler
from common import middleware, message_protocol

SERVER_HOST = os.environ["SERVER_HOST"]
SERVER_PORT = int(os.environ["SERVER_PORT"])

MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE_QUERY_1_2 = os.environ["OUTPUT_QUEUE_QUERY_1_2"]
OUTPUT_QUEUE_QUERY_3_4_5 = os.environ["OUTPUT_QUEUE_QUERY_3_4_5"]


def handle_client_request(client_socket, message_handler: message_handler.MessageHandler):
    # output_queue_query_1_2 = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE_QUERY_1_2)
    # output_queue_query_3_4_5 = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE_QUERY_3_4_5)

    try:
        while True:
            command, payload = message_protocol.external.recv_msg(client_socket)

            if command == message_protocol.external.constants.ExternalCommand.CMD_BATCH:
                serialized_query_1_2 = message_handler.serialize_query_1_2(payload)
                serialized_query_3_4_5 = message_handler.serialize_query_3_4_5(payload)

                # output_queue_query_1_2.send(serialized_query_1_2)
                # output_queue_query_3_4_5.send(serialized_query_3_4_5)


                message_protocol.external.send_msg(
                    client_socket, message_protocol.constants.ExternalCommand.CMD_ACK_BATCH
                )
                # output_queue.send(serialized_message)
                # message_protocol.external.send_msg(
                #     client_socket, message_protocol.external.MsgType.ACK
                # )
                continue

            if command == message_protocol.external.constants.ExternalCommand.CMD_EOF:
                # serialized_message = message_handler.serialize_eof_message(message[1])
                # output_queue.send(serialized_message)
                # message_protocol.external.send_msg(
                #     client_socket, message_protocol.external.MsgType.ACK
                # )
                return
    except socket.error:
        logging.error("The connection with the server was lost")
    except Exception as e:
        logging.error(e)
    finally:
        # output_queue_query_1_2.close()
        # output_queue_query_3_4_5.close()
        pass

# def handle_client_response(client_dict):
#     input_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)

#     def _consume_result(message, ack, nack):
#         client_index = 0
#         try:
#             for [message_handler_instance, client_socket] in client_dict:
#                 deserialized_message = (
#                     message_handler_instance.deserialize_result_message(message)
#                 )

#                 if not deserialized_message:
#                     client_index += 1
#                     continue

#                 message_protocol.external.send_msg(
#                     client_socket,
#                     message_protocol.external.MsgType.FRUIT_TOP,
#                     deserialized_message,
#                 )
#                 message_protocol.external.recv_msg(client_socket)
#                 break
#             client_dict.pop(client_index)
#             ack()
#         except socket.error:
#             logging.error("The connection with the server was lost")
#             client_dict.pop(client_index)
#             ack()
#         except Exception as e:
#             logging.error(e)
#             nack()
#             input_queue.stop_consuming()

#     input_queue.start_consuming(_consume_result)
#     input_queue.close()


def handle_sigterm(server_socket, client_dict, sigterm_received):
    server_socket.shutdown(socket.SHUT_RDWR)
    for [_, client_socket] in client_dict:
        client_socket.shutdown(socket.SHUT_RDWR)
    sigterm_received.value = 1


def main():
    logging.basicConfig(level=logging.INFO)
    
    with multiprocessing.Manager() as manager:
        client_dict = manager.dict()
        sigterm_received = manager.Value("c_short", 0)
        with multiprocessing.Pool(processes=os.process_cpu_count()) as processes_pool:
            # processes_pool.apply_async(handle_client_response, (client_dict,))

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
                        client_dict[message_handler_instance.client_id] = (message_handler_instance, client_socket)
                        processes_pool.apply_async(
                            handle_client_request,
                            (client_socket, message_handler_instance),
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