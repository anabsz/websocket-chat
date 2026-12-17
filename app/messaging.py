import asyncio
import json
import logging
import os
import uuid
from datetime import datetime, timezone

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message

RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://chat_user:chat_password@localhost:5672/",
)
EXCHANGE_NAME = "chat.events"

_connection = None
_publisher_channel = None
_exchange = None


async def connect_to_broker():
    """Connect to RabbitMQ and declare the shared fanout exchange."""
    while True:
        try:
            connection = await aio_pika.connect_robust(RABBITMQ_URL)
            channel = await connection.channel()
            await channel.set_qos(prefetch_count=10)
            exchange = await channel.declare_exchange(
                EXCHANGE_NAME,
                ExchangeType.FANOUT,
                durable=True,
            )
            logging.info("Conectado ao RabbitMQ. Exchange: %s", EXCHANGE_NAME)
            return connection, channel, exchange
        except (OSError, aio_pika.exceptions.AMQPException) as error:
            logging.warning("RabbitMQ indisponível: %s. Nova tentativa em 5 segundos.", error)
            await asyncio.sleep(5)


async def connect_messaging():
    """Initialize the connection used by the WebSocket message publisher."""
    global _connection, _publisher_channel, _exchange

    _connection, _publisher_channel, _exchange = await connect_to_broker()


async def create_subscriber_channel():
    """Create an independent channel for a subscriber on the shared connection."""
    if _connection is None:
        raise RuntimeError("A conexão com RabbitMQ ainda não foi inicializada.")

    channel = await _connection.channel()
    await channel.set_qos(prefetch_count=10)
    exchange = await channel.declare_exchange(
        EXCHANGE_NAME,
        ExchangeType.FANOUT,
        durable=True,
    )
    return channel, exchange


async def publish_message(username, content):
    """Publish a chat message event to all queues bound to the exchange."""
    if _exchange is None:
        raise RuntimeError("O publicador ainda não está conectado ao RabbitMQ.")

    event_id = str(uuid.uuid4())
    event = {
        "event": "message.created",
        "event_id": event_id,
        "data": {
            "username": username,
            "content": content,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        },
    }

    message = Message(
        body=json.dumps(event, ensure_ascii=False).encode("utf-8"),
        content_type="application/json",
        delivery_mode=DeliveryMode.PERSISTENT,
        message_id=event_id,
    )

    await _exchange.publish(message, routing_key="")
    logging.info("Evento publicado: %s (ID: %s)", event["event"], event_id)


async def close_messaging():
    """Close the RabbitMQ connection during application shutdown."""
    global _connection, _publisher_channel, _exchange

    if _connection is not None:
        await _connection.close()

    _connection = None
    _publisher_channel = None
    _exchange = None
