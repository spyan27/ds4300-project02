-- Source schema for the Inside Airbnb Boston listings, plus a read-only login
-- for the ingest jobs. Runs as the RDS master user on every loader start, so
-- every statement is idempotent.
--
-- Column types follow docs/source-profile.md: IDs are bigint (19-digit values
-- must never pass through a float), and price stays text because other Inside
-- Airbnb snapshots publish it as "$1,234.00". Values are stored as published;
-- cleaning happens in the lakehouse (staging), not here.

CREATE TABLE IF NOT EXISTS listings
(
    id                             BIGINT PRIMARY KEY,
    name                           TEXT,
    host_id                        BIGINT NOT NULL,
    host_profile_id                BIGINT,
    host_name                      TEXT,
    neighbourhood_group            TEXT,
    neighbourhood                  TEXT,
    latitude                       DOUBLE PRECISION,
    longitude                      DOUBLE PRECISION,
    room_type                      TEXT,
    price                          TEXT,
    minimum_nights                 INTEGER,
    number_of_reviews              INTEGER,
    last_review                    DATE,
    reviews_per_month              NUMERIC,
    calculated_host_listings_count INTEGER,
    availability_365               INTEGER,
    number_of_reviews_ltm          INTEGER,
    license                        TEXT
);

CREATE INDEX IF NOT EXISTS listings_neighbourhood_idx ON listings (neighbourhood);

-- etluser can connect and SELECT, nothing else: a leaked ETL credential or a
-- buggy job cannot modify the source system.
DO
$$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'readonly') THEN
        CREATE ROLE readonly;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'etluser') THEN
        CREATE USER etluser WITH PASSWORD 'etlpassword';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE airbnb TO readonly;
GRANT USAGE ON SCHEMA public TO readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO readonly;
GRANT readonly TO etluser;
