import asyncio
import json
import logging

from aio_pika import IncomingMessage

from app.messaging import connect_to_broker

QUEUE_NAME = "chat.statistics"


async def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
    )

    connection, channel, exchange = await connect_to_broker()

    try:
        queue = await channel.declare_queue(QUEUE_NAME, durable=True)
        await queue.bind(exchange)

        async def handle_event(message: IncomingMessage):
            async with message.process():
                event = json.loads(message.body.decode("utf-8"))
                if event.get("event") != "message.created":
                    return

                data = event.get("data", {})
                logging.info(
                    "[STATISTICS SUBSCRIBER] Mensagem recebida. "
                    "Usuário: %s | Tamanho: %s caracteres | ID: %s",
                    data.get("username", "desconhecido"),
                    len(data.get("content", "")),
                    event.get("event_id"),
                )

        await queue.consume(handle_event)
        logging.info(
            "Statistics Subscriber aguardando eventos na fila '%s'.",
            QUEUE_NAME,
        )
        await asyncio.Future()
    finally:
        await channel.close()
        await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
