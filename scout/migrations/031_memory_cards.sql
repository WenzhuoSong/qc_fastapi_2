-- Market memory cards (user's request 2026-11-29: a memory per subject that keeps what matters now and changes with
-- each day, instead of a fixed window of recent days). A subject (the market, a theme, a macro topic, a sector, a
-- stock) holds dated items — events, named views, things to check later — each active until an edit ends it.
-- Every change is an edit row with its reason and evidence; items are ended or archived, never deleted.
CREATE TABLE IF NOT EXISTS scout.memory_subjects (
    id          BIGSERIAL PRIMARY KEY,
    key         VARCHAR(80)  NOT NULL UNIQUE,              -- market | theme:<title> | topic:<slug> | sector:<ETF> | stock:<TICKER>
    kind        VARCHAR(12)  NOT NULL,                     -- market | theme | topic | sector | stock
    title       VARCHAR(80)  NOT NULL,
    aliases     JSONB        NOT NULL DEFAULT '[]',        -- words and symbols that call the card up when today's evidence names them
    state       TEXT,                                      -- 现状: one or two sentences
    status      VARCHAR(10)  NOT NULL DEFAULT 'active',    -- active | dormant
    first_seen  DATE         NOT NULL,
    last_seen   DATE         NOT NULL,
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS scout.memory_items (
    id            BIGSERIAL PRIMARY KEY,
    subject_id    BIGINT       NOT NULL REFERENCES scout.memory_subjects (id),
    kind          VARCHAR(8)   NOT NULL,                   -- event | view | watch
    text          TEXT         NOT NULL,
    happened_on   DATE         NOT NULL,                   -- when it happened
    recorded_on   DATE         NOT NULL,                   -- the session Scout recorded it
    importance    SMALLINT     NOT NULL,                   -- 1 低 | 2 中 | 3 高
    status        VARCHAR(12)  NOT NULL DEFAULT 'active',  -- active | resolved | superseded | archived
    ended_on      DATE,
    superseded_by BIGINT,
    check_on      DATE,                                    -- watch: the day it is due
    sources       JSONB        NOT NULL DEFAULT '[]',      -- [{key, label}]: the evidence of the day it was recorded
    anchors       JSONB        NOT NULL DEFAULT '[]',      -- [{symbol, close, level}]: closes on happened_on, so later moves come from Python
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_scout_memory_items_subject ON scout.memory_items (subject_id, status);

CREATE TABLE IF NOT EXISTS scout.memory_edits (
    id          BIGSERIAL PRIMARY KEY,
    asof        DATE         NOT NULL,
    subject_id  BIGINT,
    item_id     BIGINT,
    op          VARCHAR(16)  NOT NULL,
    reason      TEXT,
    evidence    JSONB,
    detail      JSONB,
    source      VARCHAR(8)   NOT NULL DEFAULT 'llm',       -- llm | python | migrate
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_scout_memory_edits_asof ON scout.memory_edits (asof);
