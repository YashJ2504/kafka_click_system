-- Table that stores every click coordinate consumed from Kafka
CREATE TABLE IF NOT EXISTS coordinates (
    id          SERIAL PRIMARY KEY,
    x           INTEGER NOT NULL,
    y           INTEGER NOT NULL,
    click_type  VARCHAR(10) NOT NULL CHECK (click_type IN ('left', 'right')),
    page_url    TEXT,
    client_ts   TIMESTAMPTZ,          -- timestamp sent by the browser
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()  -- when the consumer inserted it
);

CREATE INDEX IF NOT EXISTS idx_coordinates_click_type ON coordinates (click_type);
CREATE INDEX IF NOT EXISTS idx_coordinates_created_at ON coordinates (created_at);
