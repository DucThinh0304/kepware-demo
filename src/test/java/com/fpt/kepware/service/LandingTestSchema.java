package com.fpt.kepware.service;

import org.springframework.jdbc.core.JdbcTemplate;

/**
 * H2 (PostgreSQL mode) stand-in for infra/postgres/001 + 002. H2 has no partial indexes, so only the
 * columns and keys are reproduced. Keep in step with the real scripts.
 */
public final class LandingTestSchema {

    private LandingTestSchema() {
    }

    public static void createAndTruncate(JdbcTemplate jdbcTemplate) {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS telemetry_landing (
                  id           bigserial PRIMARY KEY,
                  item_id      text        NOT NULL,
                  num_value    double precision,
                  str_value    text,
                  quality      integer,
                  item_ts      timestamp(3) NOT NULL,
                  inserted_at  timestamp with time zone NOT NULL DEFAULT now(),
                  ingested_at  timestamp with time zone
                )
                """);
        jdbcTemplate.execute(
                "ALTER TABLE telemetry_landing ADD COLUMN IF NOT EXISTS source text NOT NULL DEFAULT 'DATALOGGER'");
        jdbcTemplate.execute("ALTER TABLE telemetry_landing ADD COLUMN IF NOT EXISTS duplicate boolean");
        jdbcTemplate.execute("ALTER TABLE telemetry_landing ADD COLUMN IF NOT EXISTS dl_numeric_id bigint");
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS reading_key (
                  item_id    text         NOT NULL,
                  item_ts    timestamp(3) NOT NULL,
                  source     text         NOT NULL,
                  landing_id bigint       NOT NULL,
                  PRIMARY KEY (item_id, item_ts)
                )
                """);
        jdbcTemplate.execute("TRUNCATE TABLE telemetry_landing");
        jdbcTemplate.execute("TRUNCATE TABLE reading_key");
    }
}
