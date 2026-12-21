-- Thesis cards for satellite holdings (user's plan 2026-12-21, journal/skill-draft/plan_stock_lifecycle_v1.md):
-- the values and business tests written at the buy, checked every close against the four exits (stop, beyond
-- take-profit, realised, unlikely). Append-only: a revision is a new row and the old one gets superseded_at.
CREATE TABLE IF NOT EXISTS scout.stock_theses (
    id             BIGSERIAL PRIMARY KEY,
    ticker         VARCHAR(16) NOT NULL,
    written_on     DATE NOT NULL,
    backfilled     BOOLEAN NOT NULL DEFAULT false,      -- written after the buy (cards for holdings bought before the plan)
    thesis         TEXT NOT NULL,
    bear           DOUBLE PRECISION,
    base           DOUBLE PRECISION NOT NULL,
    bull           DOUBLE PRECISION NOT NULL,
    also_high      BOOLEAN NOT NULL DEFAULT false,      -- history and peers also say expensive (exit 2 needs it)
    kpis           JSONB NOT NULL DEFAULT '[]',         -- [{name, threshold, check_on}]
    deadline       DATE,
    kpi_failed     BOOLEAN NOT NULL DEFAULT false,      -- set at a report when two or more business tests missed
    source         TEXT,                                -- valuation pack path and date
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    superseded_at  TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS stock_theses_active ON scout.stock_theses (ticker) WHERE superseded_at IS NULL;
