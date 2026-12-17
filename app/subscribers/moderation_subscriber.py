import json
import logging

from aio_pika import IncomingMessage

from app.messaging import create_subscriber_channel

QUEUE_NAME = "chat.moderation"
BLOCKED_TERMS = {"spam", "mensagem proibida"}


async def start_moderation_subscriber():
    """Start a subscriber that performs a simple content check and logs the result."""
    channel, exchange = await create_subscriber_channel()
    queue = await channel.declare_queue(QUEUE_NAME, durable=True)
    await queue.bind(exchange)

    async def handle_event(message: IncomingMessage):
        async with message.process():
            event = json.loads(message.body.decode("utf-8"))

            if event.get("event") != "message.created":
                return

            data = event.get("data", {})
            content = data.get("content", "")
            normalized_content = content.casefold()
            matched_terms = [
                term for term in BLOCKED_TERMS
                if term in normalized_content
            ]

            if matched_terms:
                logging.warning(
                    "[MODERATION SUBSCRIBER] Mensagem sinalizada. "
                    "Usuário: %s | Termos: %s | ID: %s",
                    data.get("username", "desconhecido"),
                    ", ".join(matched_terms),
                    event.get("event_id"),
                )
            else:
                logging.info(
                    "[MODERATION SUBSCRIBER] Mensagem analisada sem alerta. "
                    "Usuário: %s | ID: %s",
                    data.get("username", "desconhecido"),
                    event.get("event_id"),
                )

    await queue.consume(handle_event)
    logging.info("Moderation Subscriber aguardando eventos na fila '%s'.", QUEUE_NAME)
    return channel
