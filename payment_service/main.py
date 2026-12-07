import time
import random
from concurrent import futures
import grpc

import payment_pb2
import payment_pb2_grpc
from observability import init_grpc_observability, extract_trace_context, ERRORS_TOTAL

logger, tracer = init_grpc_observability("payment", metrics_port=8001)


class PaymentServiceServicer(payment_pb2_grpc.PaymentServiceServicer):
    """Класс-обработчик входящих gRPC-запросов на проверку оплаты."""

    def CheckPaymentStatus(self, request, context):
        # Извлекаем trace_id из gRPC metadata от order-service
        metadata_dict = dict(context.invocation_metadata())
        parent_ctx = extract_trace_context(metadata_dict)

        with tracer.start_as_current_span("process_payment", context=parent_ctx) as span:
            span.set_attribute("order.id", request.order_id)
            span.set_attribute("payment.amount", request.amount)

            logger.info(f"Received payment check for order {request.order_id}, amount={request.amount}")

            # Детерминированная симуляция падения по флагу для демонстрации на защите
            if request.simulate_failure:
                ERRORS_TOTAL.labels(service="payment", type="SIMULATED_FAILURE").inc()
                logger.error(f"Simulated payment failure for order {request.order_id}")
                context.set_code(grpc.StatusCode.UNAVAILABLE)
                context.set_details("Платежный шлюз временно недоступен (UNAVAILABLE)")
                return payment_pb2.PaymentResponse()

            # Рандомный сбой с вероятностью 15%
            if random.random() < 0.15:
                ERRORS_TOTAL.labels(service="payment", type="ACQUIRING_ERROR").inc()
                logger.error(f"Random acquiring failure for order {request.order_id}")
                context.set_code(grpc.StatusCode.UNAVAILABLE)
                context.set_details("Внутренняя ошибка банка. Попробуйте позже.")
                return payment_pb2.PaymentResponse()

            time.sleep(0.05)  # Небольшая задержка для наглядности span'а в Jaeger
            tx_id = f"grpc-tx-{int(time.time())}"
            logger.info(f"Payment succeeded for order {request.order_id}, tx_id={tx_id}")

            return payment_pb2.PaymentResponse(
                transaction_id=tx_id,
                status="SUCCESS",
                message="Платеж успешно одобрен и проведен."
            )


def serve():
    """Запуск gRPC сервера на порту 50051."""
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    payment_pb2_grpc.add_PaymentServiceServicer_to_server(PaymentServiceServicer(), server)
    server.add_insecure_port("[::]:50051")
    logger.info("gRPC Payment Server started on port 50051")

    server.start()
    try:
        while True:
            time.sleep(86400)
    except KeyboardInterrupt:
        server.stop(0)


if __name__ == "__main__":
    serve()
