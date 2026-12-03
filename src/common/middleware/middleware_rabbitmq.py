import pika
import random
import string
import threading
from .middleware import MessageMiddlewareQueue, MessageMiddlewareExchange

from .middleware import (
    MessageMiddlewareMessageError, 
    MessageMiddlewareDisconnectedError, 
    MessageMiddlewareCloseError
)
import pika.exceptions

EXCHANGE_DIRECT = 'direct'

def make_callback(on_message_callback):
    def callback(ch, method, properties, body):
        def ack():
            ch.basic_ack(delivery_tag=method.delivery_tag)

        def nack():
            ch.basic_nack(delivery_tag=method.delivery_tag)

        on_message_callback(body, ack, nack)
    return callback

class ConnectionManager:

    def __init__(self, host):
        self.host = host
        self.connection = pika.BlockingConnection(pika.ConnectionParameters(self.host, heartbeat=0,))
        self.channel = self.connection.channel()
        self.channel.confirm_delivery()

    def stop_consuming(self):
        try:
            if self.channel and self.channel.is_open:
                self.channel.stop_consuming()
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareCloseError(f"Error al detener el consumo: {e}")
        except Exception as e:
            raise MessageMiddlewareCloseError(f"Error inesperado al detener el consumo: {e}")

    def stop_consuming_threadsafe(self):
        try:
            if self.connection and self.connection.is_open:
                self.connection.add_callback_threadsafe(self.channel.stop_consuming)
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareCloseError(f"Error al detener el consumo de forma segura: {e}")
        except Exception as e:
            raise MessageMiddlewareCloseError(f"Error inesperado al detener el consumo de forma segura: {e}")

    def close(self):
        try:
            if self.channel and self.channel.is_open:
                self.channel.close()
            if self.connection and self.connection.is_open:
                self.connection.close()
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareCloseError(f"Error de Pika al cerrar la conexión: {e}")
        except Exception as e:
            raise MessageMiddlewareCloseError(f"Error inesperado al cerrar la conexión: {e}")

class MessageMiddlewareQueueRabbitMQ(ConnectionManager, MessageMiddlewareQueue):

    def __init__(self, host, queue_name):
        super().__init__(host)
        self.queue_name = queue_name
        self.channel.queue_declare(queue=self.queue_name, durable=True)
        self._lock = threading.Lock()

    def start_consuming(self, on_message_callback):
        try:
            # self.channel.basic_qos(prefetch_count=1)
            self.channel.basic_consume(queue=self.queue_name, on_message_callback=make_callback(on_message_callback))
            self.channel.start_consuming()
        except (pika.exceptions.AMQPConnectionError, pika.exceptions.AMQPChannelError) as e:
            raise MessageMiddlewareDisconnectedError(f"Conexión perdida en el consumidor: {e}")
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareMessageError(f"Error interno en consumidor: {e}")
        except Exception as e:
            raise MessageMiddlewareMessageError(f"Error inesperado en consumidor: {e}")

    def send(self, message):
        try:
            with self._lock:
                self.channel.basic_publish(
                    exchange='', 
                    routing_key=self.queue_name, 
                    body=message,
                    properties=pika.BasicProperties(
                        delivery_mode=pika.DeliveryMode.Persistent
                    ))
        except (pika.exceptions.AMQPConnectionError, pika.exceptions.AMQPChannelError) as e:
            raise MessageMiddlewareDisconnectedError(f"Error de conexión al enviar mensaje: {e}")
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareMessageError(f"Error interno al publicar en el exchange: {e}")
        except Exception as e:
            raise MessageMiddlewareMessageError(f"Error inesperado al enviar mensaje: {e}")

class MessageMiddlewareExchangeRabbitMQ(ConnectionManager, MessageMiddlewareExchange):
    
    def __init__(self, host, exchange_name, routing_keys, queue_name=None):
        super().__init__(host)
        self.exchange_name = exchange_name
        self.routing_keys = routing_keys
        self.channel.exchange_declare(exchange=self.exchange_name, exchange_type=EXCHANGE_DIRECT, durable=True)
        self._lock = threading.Lock()
        if queue_name is not None:
            self.queue_name = f"{queue_name}"
            self.channel.queue_declare(queue=self.queue_name, durable=True)
            for routing_key in self.routing_keys:
                self.channel.queue_bind(exchange=self.exchange_name, queue=self.queue_name, routing_key=routing_key)

    def start_consuming(self, on_message_callback):
        try:
            self.channel.basic_consume(queue=self.queue_name, on_message_callback=make_callback(on_message_callback))
            self.channel.start_consuming()
        except (pika.exceptions.AMQPConnectionError, pika.exceptions.AMQPChannelError) as e:
            raise MessageMiddlewareDisconnectedError(f"Conexión perdida en el consumidor: {e}")
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareMessageError(f"Error interno en consumidor: {e}")
        except Exception as e:
            raise MessageMiddlewareMessageError(f"Error inesperado en consumidor: {e}")

    def _publish(self, routing_key, message):
        try:
            with self._lock:
                self.channel.basic_publish(
                    exchange=self.exchange_name, 
                    routing_key=routing_key, 
                    body=message)
        except (pika.exceptions.AMQPConnectionError, pika.exceptions.AMQPChannelError) as e:
            raise MessageMiddlewareDisconnectedError(f"Error de conexión al enviar mensaje: {e}")
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareMessageError(f"Error interno al publicar en el exchange: {e}")
        except Exception as e:
            raise MessageMiddlewareMessageError(f"Error inesperado al enviar mensaje: {e}")

    def send(self, message):
        for routing_key in self.routing_keys:
            self._publish(routing_key, message)

    def send_to(self, routing_key, message):
        if routing_key not in self.routing_keys:
            raise MessageMiddlewareMessageError(f"Routing key '{routing_key}' is not registered.")

        self._publish(routing_key, message)

    def send_excluded(self, excluded_routing_keys: list, message):
        for routing_key in self.routing_keys:
            if routing_key not in excluded_routing_keys:
                self._publish(routing_key, message)
