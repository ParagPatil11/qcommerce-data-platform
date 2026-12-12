-- =====================================================================
-- sim: generator-internal state. NOT a source system; never ingested.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS sim;

CREATE TABLE IF NOT EXISTS sim.clock (
    id       INT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    seed_ts  TIMESTAMPTZ NOT NULL,   -- IST midnight of simulated day 0
    sim_ts   TIMESTAMPTZ NOT NULL    -- the simulated "now"
);

CREATE TABLE IF NOT EXISTS sim.store_profile (
    store_id       TEXT PRIMARY KEY,
    demand_factor  NUMERIC(4,2) NOT NULL
);

CREATE TABLE IF NOT EXISTS sim.stock (
    store_id    TEXT NOT NULL,
    product_id  TEXT NOT NULL,
    on_hand     INT NOT NULL,
    par_level   INT NOT NULL,
    PRIMARY KEY (store_id, product_id)
);

-- status events that have not happened yet / not yet landed as files
CREATE TABLE IF NOT EXISTS sim.pending_events (
    payload JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS sim.weather_cache (
    city        TEXT NOT NULL,
    day         DATE NOT NULL,
    precip_mm   NUMERIC(6,2) NOT NULL,
    PRIMARY KEY (city, day)
);

CREATE TABLE IF NOT EXISTS sim.step_log (
    step_id     BIGSERIAL PRIMARY KEY,
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    stats        JSONB,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
