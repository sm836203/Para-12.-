import json
import logging
import os
import time
from datetime import datetime, timezone

import pika

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("service-b")

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")


def process(text):
    time.sleep(2.5)
    return {
        "wordCount": len(text.split()),
        "characterCount": len(text),
    }


def run():
    while True:
        connection = None

        try:
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(
                    host=RABBITMQ_HOST,
                    heartbeat=30,
                    blocked_connection_timeout=30,
                )
            )
            channel = connection.channel()
            channel.queue_declare(queue="tasks", durable=True)
            channel.queue_declare(queue="results", durable=True)
            channel.basic_qos(prefetch_count=1)
            channel.confirm_delivery()

            def on_task(ch, method, properties, body):
                task = json.loads(body)
                job_id = task["id"]

                logger.info("Processing job: %s", job_id)
                result = process(task["text"])

                event = {
                    "id": job_id,
                    "result": result,
                    "completedAt": datetime.now(
                        timezone.utc
                    ).isoformat(),
                }

                ch.basic_publish(
                    exchange="",
                    routing_key="results",
                    body=json.dumps(event).encode("utf-8"),
                    properties=pika.BasicProperties(
                        delivery_mode=2,
                        content_type="application/json",
                    ),
                    mandatory=True,
                )

                ch.basic_ack(delivery_tag=method.delivery_tag)
                logger.info("Finished job: %s", job_id)

            channel.basic_consume(
                queue="tasks",
                on_message_callback=on_task,
            )

            logger.info("Waiting for tasks")
            channel.start_consuming()

        except Exception:
            logger.exception("Worker disconnected, reconnecting")
            time.sleep(3)
        finally:
            if connection and connection.is_open:
                try:
                    connection.close()
                except Exception:
                    pass


if __name__ == "__main__":
    run()
