
import json
import logging

from aio_pika import IncomingMessage

from app.messaging import create_subscriber_channel

QUEUE_NAME = "chat.statistics"


async def start_statistics_subscriber():
    """Start a subscriber responsible for counting chat messages."""
    channel, exchange = await create_subscriber_channel()
    queue = await channel.declare_queue(QUEUE_NAME, durable=True)
    await queue.bind(exchange)

    message_count = 0

    async def handle_event(message: IncomingMessage):
        nonlocal message_count

        async with message.process():
            event = json.loads(message.body.decode("utf-8"))

            if event.get("event") != "message.created":
                return

            message_count += 1

            data = event.get("data", {})

            logging.info(
                "[STATISTICS SUBSCRIBER] Mensagem recebida. "
                "Usuário: %s | Total de mensagens: %s | ID: %s",
                data.get("username", "desconhecido"),
                message_count,
                event.get("event_id"),
            )

    await queue.consume(handle_event)

    logging.info(
        "Statistics Subscriber aguardando eventos na fila '%s'.",
        QUEUE_NAME,
    )

    return channel
