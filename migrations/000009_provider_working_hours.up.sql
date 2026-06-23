-- Lumé booking-service: per-provider weekly working hours (drives slot
-- availability). One row per (provider, weekday); minutes are from local
-- midnight (540 = 09:00, 1140 = 19:00). Booking lifecycle tables land in a
-- later Phase-2 increment.
CREATE TABLE IF NOT EXISTS provider_working_hours (
    provider_id  UUID NOT NULL,
    weekday      SMALLINT NOT NULL CHECK (weekday >= 0 AND weekday <= 6),
    is_open      BOOLEAN NOT NULL DEFAULT TRUE,
    open_minute  INT NOT NULL DEFAULT 540,
    close_minute INT NOT NULL DEFAULT 1140,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (provider_id, weekday)
);
