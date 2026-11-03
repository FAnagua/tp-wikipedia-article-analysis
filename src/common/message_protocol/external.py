from . import constants, external_serializer
import socket
from asyncio import IncompleteReadError


def _send_batch_transactions(socket: socket.socket, batch):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_BATCH)
    msg += external_serializer.serialize_batch(batch)

    socket.sendall(msg) 

def _send_eof_transactions(socket: socket.socket):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_EOF)
    socket.sendall(msg)

def _send_ack(socket: socket.socket):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_ACK)
    socket.sendall(msg)

def _send_results_query_1(socket: socket.socket, results):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_RESULTS_QUERY_1)
    msg += external_serializer.serialize_batch(results)
    socket.sendall(msg)

def _send_end_q1(socket: socket.socket):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_END_Q1)
    socket.sendall(msg)

def _send_results_query_2(socket: socket.socket, results):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_RESULTS_QUERY_2)
    msg += external_serializer.serialize_batch(results)
    socket.sendall(msg)

def _send_end_q2(socket: socket.socket):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_END_Q2)
    socket.sendall(msg)

def _send_results_query_3(socket: socket.socket, results):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_RESULTS_QUERY_3)
    msg += external_serializer.serialize_batch(results)
    socket.sendall(msg)

def _send_end_q3(socket: socket.socket):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_END_Q3)
    socket.sendall(msg)

def _send_results_query_4(socket: socket.socket, results):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_RESULTS_QUERY_4)
    msg += external_serializer.serialize_batch(results)
    socket.sendall(msg)

def _send_end_q4(socket: socket.socket):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_END_Q4)
    socket.sendall(msg)

def _send_results_query_5(socket: socket.socket, results):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_RESULTS_QUERY_5)
    msg += external_serializer.serialize_batch(results)
    socket.sendall(msg)

def _send_end_q5(socket: socket.socket):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_END_Q5)
    socket.sendall(msg)

HANDLER_SEND = {
    constants.ExternalCommand.CMD_BATCH: _send_batch_transactions,
    constants.ExternalCommand.CMD_EOF: _send_eof_transactions,
    constants.ExternalCommand.CMD_ACK: _send_ack,
    constants.ExternalCommand.CMD_RESULTS_QUERY_1: _send_results_query_1,
    constants.ExternalCommand.CMD_END_Q1: _send_end_q1,
    constants.ExternalCommand.CMD_RESULTS_QUERY_2: _send_results_query_2,
    constants.ExternalCommand.CMD_END_Q2: _send_end_q2,
    constants.ExternalCommand.CMD_RESULTS_QUERY_3: _send_results_query_3,
    constants.ExternalCommand.CMD_END_Q3: _send_end_q3,
    constants.ExternalCommand.CMD_RESULTS_QUERY_4: _send_results_query_4,
    constants.ExternalCommand.CMD_END_Q4: _send_end_q4,
    constants.ExternalCommand.CMD_RESULTS_QUERY_5: _send_results_query_5,
    constants.ExternalCommand.CMD_END_Q5: _send_end_q5,
}

def send_msg(socket: socket.socket, command: constants.ExternalCommand, *args):
    handler_send = HANDLER_SEND[command]
    handler_send(socket, *args)

def _recv_sized(socket, size):
    """
    Receives exactly 'num_bytes' bytes through the provided socket.
    If no bytes are read from the socket IncompleteReadError is raised
    """
    buf = bytearray(size)
    pos = 0
    while pos < size:
        n = socket.recv_into(memoryview(buf)[pos:])
        if n == 0:
            raise IncompleteReadError(bytes(buf[:pos]), size)
        pos += n
    return bytes(buf)


def _recv_batch_transactions(socket: socket.socket):
    batch_size = external_serializer.deserialize_uint32(_recv_sized(socket, external_serializer.UINT32_SIZE))
    batch_bytes = _recv_sized(socket, batch_size)
    batch = external_serializer.deserialize_batch(batch_bytes)
    return batch

def _recv_batch_image_transactions(socket: socket.socket):
    batch_size = external_serializer.deserialize_uint32(_recv_sized(socket, external_serializer.UINT32_SIZE))
    batch_bytes = _recv_sized(socket, batch_size)
    batch = external_serializer.deserialize_batch_image(batch_bytes)
    return batch

def _recv_empty(socket: socket.socket):
    return None

HANDLER_RECV = {
    constants.ExternalCommand.CMD_BATCH: _recv_batch_transactions,
    constants.ExternalCommand.CMD_EOF: _recv_empty,
    constants.ExternalCommand.CMD_ACK: _recv_empty,
    constants.ExternalCommand.CMD_RESULTS_QUERY_1: _recv_batch_transactions,
    constants.ExternalCommand.CMD_END_Q1: _recv_empty,
    constants.ExternalCommand.CMD_RESULTS_QUERY_2: _recv_batch_image_transactions,
    constants.ExternalCommand.CMD_END_Q2: _recv_empty,
    constants.ExternalCommand.CMD_RESULTS_QUERY_3: _recv_batch_transactions,
    constants.ExternalCommand.CMD_END_Q3: _recv_empty,
    constants.ExternalCommand.CMD_RESULTS_QUERY_4: _recv_batch_transactions,
    constants.ExternalCommand.CMD_END_Q4: _recv_empty,
    constants.ExternalCommand.CMD_RESULTS_QUERY_5: _recv_batch_transactions,
    constants.ExternalCommand.CMD_END_Q5: _recv_empty,
}

def recv_msg(socket: socket.socket):
    command = external_serializer.deserialize_uint32(_recv_sized(socket, external_serializer.UINT32_SIZE))
    handler_recv = HANDLER_RECV[command]
    return (command, handler_recv(socket))