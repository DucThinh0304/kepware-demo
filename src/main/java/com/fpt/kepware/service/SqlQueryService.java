package com.fpt.kepware.service;

import java.util.List;
import java.util.Locale;
import java.util.Map;

import javax.sql.DataSource;

import com.fpt.kepware.dto.SqlQueryRequest;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Read-only hand-written SQL against InfluxDB 3 (telemetry) or PostgreSQL (alerts, onboarded devices).
 * Postgres safety comes from the READ ONLY transaction, not from parsing the SQL; the text check only
 * rejects obvious misuse early.
 */
@Service
public class SqlQueryService {

    private static final int POSTGRES_TIMEOUT_MS = 10_000;

    private final InfluxDbTelemetryService influx;
    private final DataSource dataSource;
    private final TransactionTemplate readOnlyTx;

    public SqlQueryService(
            InfluxDbTelemetryService influx, DataSource dataSource, PlatformTransactionManager txManager) {
        this.influx = influx;
        this.dataSource = dataSource;
        this.readOnlyTx = new TransactionTemplate(txManager);
        this.readOnlyTx.setReadOnly(true);
    }

    // shortcut: Postgres queries run as the app's DB user (can still read any table and call admin
    // functions like pg_read_file if that user is a superuser); give this a SELECT-only role and its own
    // DataSource before exposing the endpoint to anyone but admins.
    public List<Map<String, Object>> query(SqlQueryRequest request) {
        String sql = requireSingleSelect(request.sql());
        if (request.database() == SqlQueryRequest.Database.influx) {
            return influx.queryRawSql(sql, request.resolvedLimit());
        }
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        jdbc.setMaxRows(request.resolvedLimit());
        return readOnlyTx.execute(status -> {
            jdbc.execute("SET TRANSACTION READ ONLY");
            jdbc.execute("SET LOCAL statement_timeout = " + POSTGRES_TIMEOUT_MS);
            return jdbc.queryForList(sql);
        });
    }

    /** One SELECT/WITH statement; a trailing ';' is allowed, any other ';' is rejected. */
    static String requireSingleSelect(String raw) {
        String sql = raw == null ? "" : raw.strip();
        while (sql.endsWith(";")) {
            sql = sql.substring(0, sql.length() - 1).stripTrailing();
        }
        String head = sql.toLowerCase(Locale.ROOT);
        if (!(head.startsWith("select") || head.startsWith("with"))) {
            throw new IllegalArgumentException("Only SELECT or WITH queries are allowed");
        }
        if (sql.contains(";")) {
            throw new IllegalArgumentException("Only one statement is allowed");
        }
        return sql;
    }
}
