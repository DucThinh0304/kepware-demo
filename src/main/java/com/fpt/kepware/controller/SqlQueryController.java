package com.fpt.kepware.controller;

import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.fpt.kepware.dto.SqlQueryRequest;
import com.fpt.kepware.service.CsvExportService;
import com.fpt.kepware.service.SqlQueryService;

import jakarta.validation.Valid;

import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Read-only hand-written SQL: JSON rows by default, CSV with {@code Accept: text/csv}. */
@RestController
@RequestMapping("/api/sql")
public class SqlQueryController {

    private final SqlQueryService sqlQuery;
    private final CsvExportService csvExport;

    public SqlQueryController(SqlQueryService sqlQuery, CsvExportService csvExport) {
        this.sqlQuery = sqlQuery;
        this.csvExport = csvExport;
    }

    @PostMapping(value = "/query", produces = MediaType.APPLICATION_JSON_VALUE)
    public List<Map<String, Object>> query(@Valid @RequestBody SqlQueryRequest request) {
        return sqlQuery.query(request);
    }

    @PostMapping(value = "/query", produces = "text/csv")
    public ResponseEntity<String> queryCsv(@Valid @RequestBody SqlQueryRequest request) throws Exception {
        List<Map<String, Object>> rows = sqlQuery.query(request);
        StringWriter out = new StringWriter();
        csvExport.writeCsv(rows.isEmpty() ? List.of() : new ArrayList<>(rows.get(0).keySet()), rows, out);
        return ResponseEntity.ok()
                .contentType(new MediaType("text", "csv", StandardCharsets.UTF_8))
                .header(HttpHeaders.CONTENT_DISPOSITION,
                        ContentDisposition.attachment().filename("query_" + request.database() + ".csv").build().toString())
                .header("X-Total-Rows", String.valueOf(rows.size()))
                .body(out.toString());
    }
}
