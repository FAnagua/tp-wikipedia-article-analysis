# Todo este protocolo es sobre UDP
from enum import IntEnum
import logging
import socket
import json

class HealthCommand(IntEnum):
    CMD_PING = 0X01
    CMD_PONG = 0X02


class SocketTimeOutException(Exception):
    pass

def send_health_message(socket_udp: socket.socket, address: tuple, command: HealthCommand, service_name=None):
    if command == HealthCommand.CMD_PING:
        data = serialize_ping()
    elif command == HealthCommand.CMD_PONG:
        data = serialize_pong(service_name)
    else:
        logging.error("Invalid command to send: %s", command)
        return

    socket_udp.sendto(data, address)

def receive_health_message(socket_udp: socket.socket, timeout: float = None):
    if timeout is not None:
        socket_udp.settimeout(timeout)
    try:
        return socket_udp.recvfrom(1024)
    except socket.timeout:
        raise SocketTimeOutException("Timeout while receiving health message")

def serialize_ping():
    return json.dumps([HealthCommand.CMD_PING]).encode()

def deserialize_ping(data):
    command = json.loads(data.decode())[0]
    if command != HealthCommand.CMD_PING:
        logging.error("Invalid command received: %s", command)
    return command

def serialize_pong(node_name):
    return json.dumps([HealthCommand.CMD_PONG, node_name]).encode()

def deserialize_pong(data):
    command, service_name = json.loads(data.decode())
    
    return command, service_name