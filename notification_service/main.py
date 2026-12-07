import json
import threading
import pika
from fastapi import FastAPI

from observability import init_fastapi_observability, extract_trace_context

app = FastAPI(title="Notification Service")
logger, tracer = init_fastapi_observability(app, "notification")


def process_notification_event(ch, method, properties, body):
    try:
        headers = (properties.headers if properties and properties.headers else {}) or {}
        parent_ctx = extract_trace_context(headers)

        with tracer.start_as_current_span("send_notification", context=parent_ctx) as span:
            data = json.loads(body)
            order_id = data.get("orderId")
            routing_key = method.routing_key
            span.set_attribute("order.id", str(order_id))
            span.set_attribute("queue", routing_key)

            if routing_key == "payment_completed_queue":
                logger.info(f"NOTIFICATION: Order {order_id} paid! Notification sent to client.")
            elif routing_key == "order_cancelled_queue":
                reason = data.get("reason", "Rejected by bank")
                logger.warning(f"NOTIFICATION: Order {order_id} cancelled ({reason})! Notification sent.")

            ch.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as e:
        logger.error(f"Error processing notification: {e}")


def start_notification_consumer():
    while True:
        try:
            connection = pika.BlockingConnection(pika.ConnectionParameters(host="rabbitmq"))
            channel = connection.channel()
            channel.queue_declare(queue="payment_completed_queue", durable=True)
            channel.queue_declare(queue="order_cancelled_queue", durable=True)
            channel.basic_consume(queue="payment_completed_queue", on_message_callback=process_notification_event)
            channel.basic_consume(queue="order_cancelled_queue", on_message_callback=process_notification_event)
            logger.info("Notification Service connected to RabbitMQ and waiting for events")
            channel.start_consuming()
        except Exception as e:
            logger.error(f"RabbitMQ connection error in notification_service: {e}")
            import time
            time.sleep(5)


@app.on_event("startup")
async def startup_event():
    threading.Thread(target=start_notification_consumer, daemon=True).start()
