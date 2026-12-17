import json
import logging

from aio_pika import IncomingMessage

from app.messaging import create_subscriber_channel

QUEUE_NAME = "chat.messages"


async def start_chat_subscriber(broadcast):
    """Start the subscriber responsible for delivering messages to chat users."""
    channel, exchange = await create_subscriber_channel()
    queue = await channel.declare_queue(QUEUE_NAME, durable=True)
    await queue.bind(exchange)

    async def handle_event(message: IncomingMessage):
        async with message.process():
            event = json.loads(message.body.decode("utf-8"))

            if event.get("event") != "message.created":
                return

            data = event.get("data", {})
            logging.info(
                "[CHAT SUBSCRIBER] Evento recebido: %s (ID: %s)",
                event["event"],
                event.get("event_id"),
            )

            await broadcast({
                "type": "chat_message",
                "username": data.get("username", ""),
                "content": data.get("content", ""),
                "timestamp": data.get("timestamp", ""),
            })

    await queue.consume(handle_event)
    logging.info("Chat Subscriber aguardando eventos na fila '%s'.", QUEUE_NAME)
    return channel
