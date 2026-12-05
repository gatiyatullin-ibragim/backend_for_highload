// Package queue — асинхронная доставка через Kafka (SIS 4).
//
// Схема: API сохраняет уведомление в PostgreSQL (status=accepted, это источник правды) и
// публикует событие в топик `notifications` асинхронно, не дожидаясь ack брокера.
// Если публикация не удалась (Kafka недоступна, breaker открыт, буфер полон), запрос всё равно
// успешен: строка остаётся в accepted, и reconciler в worker-е перешлёт её позже.
// Это упрощённый transactional outbox: доставка at-least-once.
package queue

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/metrics"
	"notification-service/resilience"
)

const (
	Topic    = "notifications"
	DLQTopic = "notifications.dlq"
)

// Event — сообщение в топике. Ключ записи = UserID: события одного пользователя
// попадают в одну партицию и обрабатываются по порядку.
type Event struct {
	ID         string    `json:"id"`
	UserID     string    `json:"user_id"`
	Channel    string    `json:"channel"`
	TemplateID string    `json:"template_id"`
	Payload    string    `json:"payload"`
	CreatedAt  time.Time `json:"created_at"`
	Attempt    int       `json:"attempt,omitempty"`
	Error      string    `json:"error,omitempty"` // для DLQ
}

func Brokers(s string) []string { return strings.Split(s, ",") }

type Producer struct {
	cl *kgo.Client
	br *resilience.Breaker
}

func NewProducer(brokers string) (*Producer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(Brokers(brokers)...),
		kgo.DefaultProduceTopic(Topic),
		kgo.ProducerLinger(2*time.Millisecond), // копим батч 2 мс: меньше запросов к брокеру
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.MaxBufferedRecords(20_000),           // ограниченный буфер: при отказе Kafka не растём бесконечно
		kgo.RecordDeliveryTimeout(5*time.Second), // запись, не доставленная за 5 с, считается ошибкой
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, err
	}
	return &Producer{cl: cl, br: resilience.NewBreaker("kafka", 20, 5*time.Second, metrics.OnBreakerChange)}, nil
}

// Publish не блокирует запрос: TryProduce сразу возвращает ошибку при полном буфере.
// Результат доставки приходит в колбэк и кормит breaker.
func (p *Producer) Publish(ev Event) {
	if p == nil {
		return
	}
	if err := p.br.Allow(); err != nil {
		metrics.Produce.WithLabelValues("rejected").Inc()
		return
	}
	b, _ := json.Marshal(ev)
	p.cl.TryProduce(context.Background(), &kgo.Record{Key: []byte(ev.UserID), Value: b}, func(_ *kgo.Record, err error) {
		p.br.Done(err != nil)
		if err != nil {
			metrics.Produce.WithLabelValues("error").Inc()
			return
		}
		metrics.Produce.WithLabelValues("ok").Inc()
	})
}

// PublishSync — для reconciler-а и DLQ: нужно знать, что запись реально в Kafka.
func (p *Producer) PublishSync(ctx context.Context, topic string, evs []Event) error {
	recs := make([]*kgo.Record, len(evs))
	for i, ev := range evs {
		b, _ := json.Marshal(ev)
		recs[i] = &kgo.Record{Topic: topic, Key: []byte(ev.UserID), Value: b}
	}
	return p.cl.ProduceSync(ctx, recs...).FirstErr()
}

// Close дожидается отправки буфера (graceful shutdown), но не дольше ctx.
func (p *Producer) Close(ctx context.Context) {
	if p == nil {
		return
	}
	_ = p.cl.Flush(ctx) // по таймауту остаток буфера доставит reconciler
	p.cl.Close()
}

func NewConsumer(brokers, group string, maxPollRecords int) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(Brokers(brokers)...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(Topic),
		kgo.DisableAutoCommit(), // коммитим offset только после записи статуса в БД
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.FetchMaxWait(100*time.Millisecond),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AllowAutoTopicCreation(),
		kgo.BlockRebalanceOnPoll(),
	)
}
