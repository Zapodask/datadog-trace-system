from flask import Flask, jsonify
from ddtrace import tracer, patch_all
import grpc

import sys

sys.path.append("./proto")
import service_pb2
import service_pb2_grpc

patch_all()

app = Flask(__name__)

GRPC_HOST = "grpc-api:50051"


def call_grpc_service():
    channel = grpc.insecure_channel(GRPC_HOST)
    stub = service_pb2_grpc.ApiServiceStub(channel)

    try:
        response = stub.GetStatus(service_pb2.StatusRequest())
        return {
            "message": response.message,
            "status": response.status,
            "datadog": response.datadog,
        }
    except grpc.RpcError as e:
        return {"error": str(e), "status": "error"}
    finally:
        channel.close()


@app.route("/")
def index():
    span = tracer.current_span()
    if span:
        span.set_tag("endpoint", "/")
        span.set_tag("custom", "flask_calling_grpc")

    return jsonify(
        {
            "message": "API Flask rodando com Datadog 🎯",
            "status": "ok",
            "calling_grpc": False,
        }
    )


@app.route("/call-grpc")
def call_grpc():
    span = tracer.current_span()
    if span:
        span.set_tag("endpoint", "/call-grpc")
        span.set_tag("downstream", "grpc-api")

    grpc_response = call_grpc_service()

    return jsonify(
        {
            "message": "Flask chamou gRPC com sucesso! 🚀",
            "grpc_response": grpc_response,
            "trace_propagated": True,
        }
    )


@app.route("/health")
def health():
    return jsonify({"status": "healthy"})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000)
