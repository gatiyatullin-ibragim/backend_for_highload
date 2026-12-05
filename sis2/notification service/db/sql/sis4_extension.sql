-- SIS 4: частичный индекс для reconciler-а (уведомления, зависшие в accepted).
-- Содержит только строки со status = 1, поэтому маленький: worker переводит строку в
-- delivered/failed за доли секунды, и она сразу уходит из индекса.
-- Цена: status входит в предикат индекса => UPDATE статуса больше не HOT (см. scale/REPORT.md).
CREATE INDEX IF NOT EXISTS notifications_pending_idx ON notifications (created_at) WHERE status = 1;

-- Водяной знак reconciler-а: общий для всех реплик worker-а (под advisory lock), чтобы каждая
-- зависшая строка пересылалась один раз, а не по разу каждым подом.
CREATE TABLE IF NOT EXISTS reconciler_state (
  id    int PRIMARY KEY,
  since timestamptz NOT NULL
);
INSERT INTO reconciler_state VALUES (1, '-infinity') ON CONFLICT DO NOTHING;
