import json
import logging
import os
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import pika
from fastapi import FastAPI, HTTPException, Response
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("service-a")

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
jobs = {}
jobs_lock = threading.Lock()


def connect():
    return pika.BlockingConnection(
        pika.ConnectionParameters(
            host=RABBITMQ_HOST,
            heartbeat=30,
            blocked_connection_timeout=30,
        )
    )


def prepare_queues(channel):
    channel.queue_declare(queue="tasks", durable=True)
    channel.queue_declare(queue="results", durable=True)


def consume_results():
    while True:
        try:
            connection = connect()
            channel = connection.channel()
            prepare_queues(channel)

            def on_result(ch, method, properties, body):
                try:
                    event = json.loads(body)
                    job_id = event["id"]

                    with jobs_lock:
                        if job_id in jobs:
                            if jobs[job_id]["status"] != "DONE":
                                jobs[job_id]["status"] = "DONE"
                                jobs[job_id]["result"] = event["result"]
                                jobs[job_id]["completedAt"] = event["completedAt"]
                                logger.info("Job completed: %s", job_id)
                            else:
                                logger.info("Duplicate result ignored: %s", job_id)
                        else:
                            logger.warning("Unknown job result: %s", job_id)

                    ch.basic_ack(delivery_tag=method.delivery_tag)
                except Exception:
                    logger.exception("Could not process result")
                    ch.basic_nack(
                        delivery_tag=method.delivery_tag,
                        requeue=False,
                    )

            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(
                queue="results",
                on_message_callback=on_result,
            )
            logger.info("Listening to results")
            channel.start_consuming()
        except Exception:
            logger.exception("Result consumer disconnected")
            time.sleep(3)


@asynccontextmanager
async def lifespan(app):
    thread = threading.Thread(target=consume_results, daemon=True)
    thread.start()
    yield


app = FastAPI(title="Async Jobs API", lifespan=lifespan)


class JobRequest(BaseModel):
    text: str = Field(min_length=1)


@app.post("/jobs", status_code=202)
def create_job(payload: JobRequest, response: Response):
    job_id = str(uuid.uuid4())

    task = {
        "id": job_id,
        "text": payload.text,
    }

    with jobs_lock:
        jobs[job_id] = {
            "id": job_id,
            "status": "ACCEPTED",
            "result": None,
            "completedAt": None,
        }

    try:
        connection = connect()
        try:
            channel = connection.channel()
            prepare_queues(channel)
            channel.confirm_delivery()

            channel.basic_publish(
                exchange="",
                routing_key="tasks",
                body=json.dumps(task).encode("utf-8"),
                properties=pika.BasicProperties(
                    delivery_mode=2,
                    content_type="application/json",
                ),
                mandatory=True,
            )
        finally:
            connection.close()
    except Exception:
        with jobs_lock:
            jobs.pop(job_id, None)
        logger.exception("Failed to publish job")
        raise HTTPException(
            status_code=503,
            detail="RabbitMQ is unavailable",
        )

    response.headers["Location"] = f"/jobs/{job_id}"
    logger.info("Job accepted: %s", job_id)
    return {"id": job_id, "status": "ACCEPTED"}


@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    with jobs_lock:
        job = jobs.get(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="Job not found")
        return job.copy()


@app.get("/health")
def health():
    return {"status": "ok"}
