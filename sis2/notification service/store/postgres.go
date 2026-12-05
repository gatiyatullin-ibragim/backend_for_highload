package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Коды из SIS 3 (см. db/sql/expr_smallint.env).
var channelCode = map[string]int16{"push": 1, "email": 2, "sms": 3, "in-app": 4}
var statusName = map[int16]string{1: "accepted", 2: "in_queue", 3: "delivered", 4: "failed"}
var statusCode = map[string]int16{"accepted": 1, "in_queue": 2, "delivered": 3, "failed": 4}
var channelName = map[int16]string{1: "push", 2: "email", 3: "sms", 4: "in-app"}

// Postgres — запись на primary, чтение статуса на реплике (SIS 3, §6–§8).
// Оба адреса идут через PgBouncer (transaction pooling): w -> :6432/notif, r -> :6432/notif_ro.
type Postgres struct {
	w, r *pgxpool.Pool
	// Окно read-your-writes: статус свежего уведомления читаем с primary, потому что
	// реплика отстаёт (в замерах до 124 мс под нагрузкой). Окно с запасом над этим лагом.
	ryw time.Duration
	// SIS 4: asyncCommit=true => SET LOCAL synchronous_commit = off в транзакции Create.
	// Коммит не ждёт fsync WAL (узкое место IO:WalSync, scale/REPORT.md §4); цена — при падении
	// PostgreSQL теряются последние ≤ 3×wal_writer_delay (≈600 мс) принятых уведомлений.
	asyncCommit bool
	txCreate    bool // DB_CREATE_MODE=tx: старый многошаговый Create (для сравнения)
}

// NewPostgres: readURL может быть пустым — тогда читаем с того же пула, что и пишем.
func NewPostgres(ctx context.Context, writeURL, readURL string, ryw time.Duration) (*Postgres, error) {
	w, err := newPool(ctx, writeURL)
	if err != nil {
		return nil, fmt.Errorf("write pool: %w", err)
	}
	r := w
	if readURL != "" {
		if r, err = newPool(ctx, readURL); err != nil {
			w.Close()
			return nil, fmt.Errorf("read pool: %w", err)
		}
	}
	return &Postgres{w: w, r: r, ryw: ryw, asyncCommit: os.Getenv("DB_ASYNC_COMMIT") == "1",
		txCreate: os.Getenv("DB_CREATE_MODE") == "tx"}, nil
}

func newPool(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	// PgBouncer в transaction-режиме: следующий запрос может уйти на другое серверное соединение,
	// поэтому не используем именованные prepared statements (pgx по умолчанию их делает).
	// CacheDescribe кэширует только описание запроса и работает с любой версией PgBouncer.
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheDescribe
	// Пул приложения больше, чем у PgBouncer (8 серверных соединений): очередь ждёт в PgBouncer.
	cfg.MaxConns = 32
	if v, err := strconv.Atoi(os.Getenv("DB_MAX_CONNS")); err == nil && v > 0 {
		cfg.MaxConns = int32(v) // SIS 4: в k8s реплик много, общий бюджет соединений делит PgBouncer
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// notification_id для клиента = "<id>-<unix секунды создания>".
// Секунда создания нужна для partition pruning в GetStatus (таблица партицирована по created_at).
func formatID(id int64, created time.Time) string {
	return fmt.Sprintf("%d-%d", id, created.Unix())
}

func parseID(s string) (id, unix int64, err error) {
	a, b, ok := strings.Cut(s, "-")
	if !ok {
		return 0, 0, ErrInvalid
	}
	if id, err = strconv.ParseInt(a, 10, 64); err != nil {
		return 0, 0, ErrInvalid
	}
	if unix, err = strconv.ParseInt(b, 10, 64); err != nil {
		return 0, 0, ErrInvalid
	}
	return id, unix, nil
}

func (p *Postgres) Create(ctx context.Context, n NewNotification) (string, bool, error) {
	uid, err := strconv.ParseInt(n.UserID, 10, 64)
	if err != nil {
		return "", false, fmt.Errorf("%w: user_id must be a number", ErrInvalid)
	}
	ch, ok := channelCode[n.Channel]
	if !ok {
		return "", false, fmt.Errorf("%w: unknown channel %q", ErrInvalid, n.Channel)
	}
	title := n.TemplateID
	if title == "" {
		title = "notification"
	}

	if p.txCreate {
		return p.createTx(ctx, n, uid, ch, title)
	}

	// SIS 4: одна команда вместо транзакции из 4–5 команд. Data-modifying CTE атомарна сама по себе
	// (неявная транзакция), а до PgBouncer/PostgreSQL идёт один round-trip. Под нагрузкой серверное
	// соединение пула больше не простаивает в `idle in transaction`, ожидая следующую команду
	// от приложения, — это и было узким местом записи (scale/REPORT.md §4).
	var (
		id      int64
		created time.Time
	)
	if n.IdempotencyKey == "" {
		err = p.w.QueryRow(ctx,
			`INSERT INTO notifications (id, user_id, created_at, channel, status, is_read, title, body)
			 VALUES (nextval('notif_id_seq'), $1, now(), $2, 1, false, $3, $4)
			 RETURNING id, created_at`, uid, ch, title, n.Payload).Scan(&id, &created)
		if err != nil {
			return "", false, err
		}
		return formatID(id, created), true, nil
	}
	err = p.w.QueryRow(ctx,
		`WITH k AS (
		   INSERT INTO idempotency_keys (key, notification_id, created_at)
		   VALUES ($1, nextval('notif_id_seq'), now())
		   ON CONFLICT (key) DO NOTHING
		   RETURNING notification_id, created_at)
		 INSERT INTO notifications (id, user_id, created_at, channel, status, is_read, title, body)
		 SELECT notification_id, $2, created_at, $3, 1, false, $4, $5 FROM k
		 RETURNING id, created_at`, n.IdempotencyKey, uid, ch, title, n.Payload).Scan(&id, &created)
	if err == nil {
		return formatID(id, created), true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", false, err
	}
	// Ключ уже был (повтор запроса): ON CONFLICT дождался коммита первой вставки, читаем её id.
	err = p.w.QueryRow(ctx,
		`SELECT notification_id, created_at FROM idempotency_keys WHERE key = $1`,
		n.IdempotencyKey).Scan(&id, &created)
	if err != nil {
		return "", false, err
	}
	return formatID(id, created), false, nil
}

// createTx — исходный вариант SIS 3 (BEGIN; INSERT ключа; INSERT строки; COMMIT), оставлен для
// воспроизведения замеров C/D: DB_CREATE_MODE=tx. Только в нём действует DB_ASYNC_COMMIT=1.
func (p *Postgres) createTx(ctx context.Context, n NewNotification, uid int64, ch int16, title string) (string, bool, error) {
	tx, err := p.w.Begin(ctx)
	if err != nil {
		return "", false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if p.asyncCommit {
		// SET LOCAL действует только до конца транзакции => совместимо с PgBouncer transaction mode.
		if _, err := tx.Exec(ctx, `SET LOCAL synchronous_commit = off`); err != nil {
			return "", false, err
		}
	}

	var (
		id      int64
		created time.Time
	)
	if n.IdempotencyKey != "" {
		// UNIQUE по ключу: параллельный дубль ждёт коммита первого, затем получает ErrNoRows.
		err = tx.QueryRow(ctx,
			`INSERT INTO idempotency_keys (key, notification_id, created_at)
			 VALUES ($1, nextval('notif_id_seq'), now())
			 ON CONFLICT (key) DO NOTHING
			 RETURNING notification_id, created_at`, n.IdempotencyKey).Scan(&id, &created)
		if errors.Is(err, pgx.ErrNoRows) {
			err = tx.QueryRow(ctx,
				`SELECT notification_id, created_at FROM idempotency_keys WHERE key = $1`,
				n.IdempotencyKey).Scan(&id, &created)
			if err != nil {
				return "", false, err
			}
			return formatID(id, created), false, nil
		}
		if err != nil {
			return "", false, err
		}
	} else if err = tx.QueryRow(ctx, `SELECT nextval('notif_id_seq'), now()`).Scan(&id, &created); err != nil {
		return "", false, err
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO notifications (id, user_id, created_at, channel, status, is_read, title, body)
		 VALUES ($1, $2, $3, $4, 1, false, $5, $6)`,
		id, uid, created, ch, title, n.Payload)
	if err != nil {
		return "", false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", false, err
	}
	return formatID(id, created), true, nil
}

func (p *Postgres) Status(ctx context.Context, id string) (string, error) {
	nid, unix, err := parseID(id)
	if err != nil {
		return "", err
	}
	pool := p.r
	// Свежее уведомление читаем с primary (read-your-writes). unix обрезает доли секунды,
	// поэтому реальный возраст на <1 с меньше посчитанного: окно ryw надо брать >= 2–3 с.
	if time.Since(time.Unix(unix, 0)) < p.ryw {
		pool = p.w
	}
	var st int16
	// Диапазон по created_at (секунда создания) => partition pruning: читается одна партиция.
	err = pool.QueryRow(ctx,
		`SELECT status FROM notifications
		 WHERE id = $1
		   AND created_at >= to_timestamp($2::bigint::double precision)
		   AND created_at <  to_timestamp($2::bigint::double precision + 1)`,
		nid, unix).Scan(&st)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	return statusName[st], nil
}

// UpdateStatuses — один UPDATE на всю пачку worker-а (unnest массивов) вместо N отдельных:
// N round-trip-ов и N коммитов (N fsync WAL) превращаются в один.
// `status = 1` делает повторную обработку того же события no-op (идемпотентный consumer).
func (p *Postgres) UpdateStatuses(ctx context.Context, ups []StatusUpdate) (int64, error) {
	if len(ups) == 0 {
		return 0, nil
	}
	ids := make([]int64, 0, len(ups))
	secs := make([]int64, 0, len(ups))
	sts := make([]int16, 0, len(ups))
	for _, u := range ups {
		id, unix, err := parseID(u.ID)
		if err != nil {
			continue
		}
		code, ok := statusCode[u.Status]
		if !ok {
			continue
		}
		ids, secs, sts = append(ids, id), append(secs, unix), append(sts, code)
	}
	tag, err := p.w.Exec(ctx,
		`UPDATE notifications n SET status = v.st
		   FROM unnest($1::bigint[], $2::bigint[], $3::smallint[]) AS v(id, sec, st)
		  WHERE n.id = v.id
		    AND n.created_at >= to_timestamp(v.sec::double precision)
		    AND n.created_at <  to_timestamp(v.sec::double precision + 1)
		    AND n.status = 1`, ids, secs, sts)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// Reconcile берёт транзакционный advisory lock: при нескольких репликах worker-а reconciler
// в каждый момент работает только в одной (xact-lock совместим с PgBouncer transaction mode).
// Частичный индекс notifications_pending_idx (db/sql/sis4_extension.sql) держит только accepted.
func (p *Postgres) Reconcile(ctx context.Context, olderThan time.Duration, full bool, limit int, publish func([]Pending) error) (int, error) {
	tx, err := p.w.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(4242)`).Scan(&locked); err != nil || !locked {
		return 0, err
	}
	if full {
		if _, err := tx.Exec(ctx, `UPDATE reconciler_state SET since = '-infinity' WHERE id = 1`); err != nil {
			return 0, err
		}
	}
	rows, err := tx.Query(ctx,
		`SELECT id, created_at, user_id, channel, title, body FROM notifications
		  WHERE status = 1
		    AND created_at <  now() - make_interval(secs => $1)
		    AND created_at >= now() - interval '24 hours'
		    AND created_at > (SELECT since FROM reconciler_state WHERE id = 1)
		  ORDER BY created_at LIMIT $2`, olderThan.Seconds(), limit)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var out []Pending
	for rows.Next() {
		var (
			id, uid int64
			ca      time.Time
			ch      int16
			title   string
			body    string
		)
		if err := rows.Scan(&id, &ca, &uid, &ch, &title, &body); err != nil {
			return 0, err
		}
		out = append(out, Pending{ID: formatID(id, ca), UserID: strconv.FormatInt(uid, 10),
			Channel: channelName[ch], TemplateID: title, Payload: body, CreatedAt: ca})
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	rows.Close()
	if len(out) == 0 {
		return 0, tx.Commit(ctx) // фиксируем сброс знака при full
	}
	// Публикуем, держа транзакцию (и advisory lock): знак сдвинется только после успешной
	// отправки. Прогон R2: при сдвиге ДО отправки 346k строк, «опубликованных» в недоступную
	// Kafka, выпали из пересмотра до следующего полного прохода.
	if err := publish(out); err != nil {
		return 0, err // rollback: знак на месте
	}
	if _, err := tx.Exec(ctx, `UPDATE reconciler_state SET since = $1 WHERE id = 1`, out[len(out)-1].CreatedAt); err != nil {
		return 0, err
	}
	return len(out), tx.Commit(ctx)
}

func (p *Postgres) Ping(ctx context.Context) error { return p.w.Ping(ctx) }

func (p *Postgres) Close() {
	p.w.Close()
	if p.r != p.w {
		p.r.Close()
	}
}
