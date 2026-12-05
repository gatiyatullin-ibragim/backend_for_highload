// Package store — хранилище уведомлений за gRPC-сервером.
// Две реализации: Memory (как в SIS 2, для тестов) и Postgres (БД из SIS 3).
package store

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotFound = errors.New("notification not found")
	ErrInvalid  = errors.New("invalid argument")
)

// NewNotification — то, что приходит в SendNotification.
type NewNotification struct {
	IdempotencyKey string
	UserID         string
	TemplateID     string
	Channel        string // push, email, sms, in-app
	Payload        string
}

type Store interface {
	// Create сохраняет уведомление. created=false — ключ идемпотентности уже встречался,
	// возвращается id первого уведомления.
	Create(ctx context.Context, n NewNotification) (id string, created bool, err error)
	// Status возвращает статус: accepted / in_queue / delivered / failed.
	Status(ctx context.Context, id string) (string, error)

	// SIS 4 (worker / reconciler / readiness):

	// UpdateStatuses пачкой переводит уведомления из accepted в финальный статус.
	// Уже финальные строки не трогает (повторная доставка того же события безопасна).
	UpdateStatuses(ctx context.Context, ups []StatusUpdate) (int64, error)
	// Зависшие уведомления: в accepted дольше olderThan (событие не дошло до Kafka).
	// Reconcile выбирает до limit зависших строк и отдаёт их publish в той же транзакции.
	// Водяной знак (reconciler_state, общий для всех worker-ов) сдвигается, только если publish
	// успешен, — иначе строки останутся на следующий раз. full=true сбрасывает знак (полный пересмотр).
	Reconcile(ctx context.Context, olderThan time.Duration, full bool, limit int, publish func([]Pending) error) (int, error)
	Ping(ctx context.Context) error
	Close()
}

type StatusUpdate struct {
	ID     string
	Status string // delivered / failed
}

type Pending struct {
	ID, UserID, Channel, TemplateID, Payload string
	CreatedAt                                time.Time
}
