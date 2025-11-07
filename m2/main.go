package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"time"

	pb "m2/proto"

	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/grpc"
	grpctrace "gopkg.in/DataDog/dd-trace-go.v1/contrib/google.golang.org/grpc"
	"gopkg.in/DataDog/dd-trace-go.v1/ddtrace/tracer"
)

type server struct {
	pb.UnimplementedApiServiceServer
	rabbitConn    *amqp.Connection
	rabbitChannel *amqp.Channel
}

func connectRabbitMQ() (*amqp.Connection, *amqp.Channel, error) {
	rabbitmqURL := os.Getenv("RABBITMQ_URL")
	if rabbitmqURL == "" {
		rabbitmqURL = "amqp://admin:admin@rabbitmq:5672/"
	}

	conn, err := amqp.Dial(rabbitmqURL)
	if err != nil {
		return nil, nil, fmt.Errorf("error connecting to RabbitMQ: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, nil, fmt.Errorf("error creating channel: %w", err)
	}

	_, err = ch.QueueDeclare(
		"task_queue", // nome da fila
		true,         // durable
		false,        // delete when unused
		false,        // exclusive
		false,        // no-wait
		nil,          // arguments
	)
	if err != nil {
		ch.Close()
		conn.Close()
		return nil, nil, fmt.Errorf("error declaring queue: %w", err)
	}

	log.Println("✅ RabbitMQ connected")
	return conn, ch, nil
}

func connectRabbitMQWithRetry() (*amqp.Connection, *amqp.Channel, error) {
	var conn *amqp.Connection
	var ch *amqp.Channel
	var err error

	for i := 0; i < 10; i++ {
		conn, ch, err = connectRabbitMQ()
		if err == nil {
			break
		}
		log.Printf("Attempt %d: %v. Retrying in 5 seconds...", i+1, err)
		time.Sleep(5 * time.Second)
	}

	return conn, ch, err
}

func (s *server) publishToQueue(ctx context.Context, message string) error {
	span, spanCtx := tracer.StartSpanFromContext(ctx, "rabbitmq.publish")
	defer span.Finish()

	span.SetTag("messaging.system", "rabbitmq")
	span.SetTag("messaging.destination", "task_queue")
	span.SetTag("messaging.operation", "send")
	span.SetTag("span.kind", "producer")

	if s.rabbitChannel == nil {
		return fmt.Errorf("canal RabbitMQ não está disponível")
	}

	headers := amqp.Table{}
	carrier := &messageCarrier{headers: headers}

	err := tracer.Inject(span.Context(), carrier)
	if err != nil {
		log.Printf("⚠️  Error injecting trace context: %v", err)
	}

	err = s.rabbitChannel.PublishWithContext(
		spanCtx,
		"",           // exchange
		"task_queue", // routing key
		false,        // mandatory
		false,        // immediate
		amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "text/plain",
			Body:         []byte(message),
			Timestamp:    time.Now(),
			Headers:      headers,
		},
	)
	if err != nil {
		log.Printf("❌ Error publishing message: %v", err)
		return err
	}

	log.Printf("📤 Message published to RabbitMQ: %s", message)
	return nil
}

type messageCarrier struct {
	headers amqp.Table
}

func (c *messageCarrier) Set(key, val string) {
	c.headers[key] = val
}

func (c *messageCarrier) ForeachKey(handler func(key, val string) error) error {
	for k, v := range c.headers {
		if vs, ok := v.(string); ok {
			if err := handler(k, vs); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *server) GetStatus(ctx context.Context, req *pb.StatusRequest) (*pb.StatusResponse, error) {
	span, _ := tracer.SpanFromContext(ctx)
	if span != nil {
		span.SetTag("custom.tag", "grpc_example")
		span.SetTag("endpoint", "GetStatus")
	}

	log.Println("GetStatus chamado")

	message := fmt.Sprintf("GetStatus chamado em %s", time.Now().Format(time.RFC3339))
	err := s.publishToQueue(ctx, message)

	rabbitmqStatus := "ok"
	if err != nil {
		rabbitmqStatus = fmt.Sprintf("erro: %v", err)
	}

	return &pb.StatusResponse{
		Message: fmt.Sprintf("API gRPC funcionando! 🚀 | RabbitMQ: %s", rabbitmqStatus),
		Status:  "ok",
		Datadog: "integrado",
	}, nil
}

func (s *server) HealthCheck(ctx context.Context, req *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{
		Status: "healthy",
	}, nil
}

func main() {
	tracer.Start(
		tracer.WithService("grpc-api"),
		tracer.WithEnv("local"),
		tracer.WithServiceVersion("1.0.0"),
	)
	defer tracer.Stop()

	conn, ch, err := connectRabbitMQWithRetry()
	if err != nil {
		log.Fatalf("Não foi possível conectar ao RabbitMQ após várias tentativas: %v", err)
	}

	defer conn.Close()
	defer ch.Close()

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Falha ao escutar: %v", err)
	}

	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(grpctrace.UnaryServerInterceptor()),
		grpc.StreamInterceptor(grpctrace.StreamServerInterceptor()),
	)

	pb.RegisterApiServiceServer(grpcServer, &server{
		rabbitConn:    conn,
		rabbitChannel: ch,
	})

	log.Println("Servidor gRPC rodando na porta 50051...")
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Falha ao servir: %v", err)
	}
}
