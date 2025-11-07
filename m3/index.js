const express = require("express");
const amqp = require("amqplib");
const tracer = require("dd-trace").init({
  service: "node-rabbitmq-consumer",
  env: "local",
  version: "1.0.0",
  logInjection: true,
});

const winston = require("winston");

const logger = winston.createLogger({
  level: "info",
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.errors({ stack: true }),
    winston.format.json(),
  ),
  defaultMeta: {
    service: "node-rabbitmq-consumer",
    env: "local",
    version: "1.0.0",
  },
  transports: [new winston.transports.Console()],
});

const app = express();
app.use(express.json());

const RABBITMQ_URL =
  process.env.RABBITMQ_URL || "amqp://admin:admin@rabbitmq:5672";
const QUEUE_NAME = "task_queue";

let channel = null;
let connection = null;

function extractTraceContext(headers) {
  const traceId = headers["x-datadog-trace-id"];
  const parentId = headers["x-datadog-parent-id"];
  const samplingPriority = headers["x-datadog-sampling-priority"];

  if (traceId && parentId) {
    return {
      traceId: traceId.toString(),
      parentId: parentId.toString(),
      samplingPriority: samplingPriority
        ? parseInt(samplingPriority.toString())
        : 1,
    };
  }
  return null;
}

async function connectRabbitMQ() {
  try {
    connection = await amqp.connect(RABBITMQ_URL);
    channel = await connection.createChannel();
    await channel.assertQueue(QUEUE_NAME, { durable: true });

    logger.info("Conectado ao RabbitMQ", {
      queue: QUEUE_NAME,
      event: "rabbitmq.connected",
    });

    channel.consume(
      QUEUE_NAME,
      (msg) => {
        if (msg !== null) {
          const traceContext = extractTraceContext(
            msg.properties.headers || {},
          );

          const spanOptions = {
            tags: {
              "messaging.system": "rabbitmq",
              "messaging.destination": QUEUE_NAME,
              "messaging.operation": "receive",
              "span.kind": "consumer",
            },
          };

          if (traceContext) {
            spanOptions.childOf = tracer
              .startSpan("rabbitmq.consume", {
                tags: {
                  "_dd.parent_id": traceContext.parentId,
                  "_dd.trace_id": traceContext.traceId,
                },
              })
              .context();
          }

          const span = tracer.startSpan("rabbitmq.consume", spanOptions);

          const content = msg.content.toString();

          logger.info("Mensagem recebida do RabbitMQ", {
            message: content,
            queue: QUEUE_NAME,
            event: "message.received",
            dd: {
              trace_id: span.context().toTraceId(),
              span_id: span.context().toSpanId(),
            },
          });

          // Processar mensagem
          processMessage(content, span);

          // Acknowledge da mensagem
          channel.ack(msg);

          logger.info("Mensagem processada com sucesso", {
            message: content,
            event: "message.processed",
            dd: {
              trace_id: span.context().toTraceId(),
              span_id: span.context().toSpanId(),
            },
          });

          span.finish();
        }
      },
      { noAck: false },
    );
  } catch (error) {
    logger.error("Erro ao conectar no RabbitMQ", {
      error: error.message,
      stack: error.stack,
      event: "rabbitmq.connection.error",
    });
    setTimeout(connectRabbitMQ, 5000); // Retry após 5s
  }
}

function processMessage(message, parentSpan) {
  const span = tracer.startSpan("process.message", {
    childOf: parentSpan.context(),
    tags: {
      "message.content": message,
    },
  });

  logger.info("Processando mensagem", {
    message: message,
    event: "message.processing",
    dd: {
      trace_id: span.context().toTraceId(),
      span_id: span.context().toSpanId(),
    },
  });

  setTimeout(() => {
    logger.info("Mensagem processada", {
      message: message,
      event: "message.processed.completed",
      dd: {
        trace_id: span.context().toTraceId(),
        span_id: span.context().toSpanId(),
      },
    });
    span.finish();
  }, 5000);
}

app.get("/", (req, res) => {
  logger.info("Endpoint raiz acessado", {
    event: "endpoint.root",
    endpoint: "/",
  });

  res.json({
    message: "API Node.js com RabbitMQ 🐰",
    status: "ok",
    queue: QUEUE_NAME,
    rabbitmq_connected: channel !== null,
  });
});

app.get("/health", (req, res) => {
  const isHealthy = channel !== null;

  logger.info("Health check", {
    event: "health.check",
    rabbitmq_status: isHealthy ? "connected" : "disconnected",
  });

  res.json({
    status: "healthy",
    rabbitmq: isHealthy ? "connected" : "disconnected",
  });
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  logger.info("Servidor iniciado", {
    port: PORT,
    event: "server.started",
  });
  connectRabbitMQ();
});

process.on("SIGINT", async () => {
  logger.info("Encerrando aplicação", {
    event: "server.shutdown",
  });

  if (channel) await channel.close();
  if (connection) await connection.close();
  process.exit(0);
});
