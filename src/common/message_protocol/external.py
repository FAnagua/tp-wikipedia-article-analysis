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

def _send_ack_batch(socket: socket.socket):
    msg = external_serializer.serialize_uint32(constants.ExternalCommand.CMD_ACK_BATCH)
    socket.sendall(msg)

HANDLER_SEND = {
    constants.ExternalCommand.CMD_BATCH: _send_batch_transactions,
    constants.ExternalCommand.CMD_EOF: _send_eof_transactions,
    constants.ExternalCommand.CMD_ACK_BATCH: _send_ack_batch,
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

def _recv_empty(socket: socket.socket):
    return None

HANDLER_RECV = {
    constants.ExternalCommand.CMD_BATCH: _recv_batch_transactions,
    constants.ExternalCommand.CMD_EOF: _recv_empty,
    constants.ExternalCommand.CMD_ACK_BATCH: _recv_empty,
}

def recv_msg(socket: socket.socket):
    command = external_serializer.deserialize_uint32(_recv_sized(socket, external_serializer.UINT32_SIZE))
    handler_recv = HANDLER_RECV[command]
    return (command, handler_recv(socket))