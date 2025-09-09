package org.embulk.output.ducklake;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.StringJoiner;
import org.embulk.spi.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class DucklakeConnector {
    private static final Logger logger = LoggerFactory.getLogger(DucklakeConnector.class);
    private final DucklakeOutputPlugin.PluginTask task;
    private Connection conn;
    private final String catalogName = "ducklake_catalog";

    DucklakeConnector(DucklakeOutputPlugin.PluginTask task) {
        this.task = task;
    }

    void connect() {
        try {
            this.conn = DriverManager.getConnection("jdbc:duckdb:");
            try (Statement st = conn.createStatement()) {
                st.execute("INSTALL ducklake;");
                if ("postgres".equalsIgnoreCase(task.getCatalogType())) {
                    st.execute("INSTALL postgres;");
                } else if ("sqlite".equalsIgnoreCase(task.getCatalogType())) {
                    st.execute("INSTALL sqlite;");
                }
                st.execute("SET ducklake_max_retry_count=" + task.getDucklakeMaxRetryCount() + ";");

                String attach;
                if ("duckdb".equalsIgnoreCase(task.getCatalogType())) {
                    attach = String.format(Locale.ROOT,
                            "ATTACH 'ducklake:metadata.ducklake' AS %s;",
                            catalogName);
                } else {
                    StringJoiner params = new StringJoiner(", ");
                    params.add("DATA_PATH '" + task.getDataPath() + "'");
                    if (task.getMetaSchema() != null) {
                        params.add("META_SCHEMA '" + task.getMetaSchema() + "'");
                    }
                    attach = String.format(Locale.ROOT,
                            "ATTACH 'ducklake:%s:%s' AS %s (%s);",
                            task.getCatalogType(), task.getCatalogUrl(), catalogName, params);
                }
                st.execute(attach);

                // Optional secret for GCS/S3
                if (task.getPublicKey() != null && task.getSecretKey() != null) {
                    if ("GCS".equalsIgnoreCase(task.getStorageType())) {
                        st.execute(String.format(Locale.ROOT,
                                "CREATE SECRET (TYPE gcs, KEY_ID '%s', SECRET '%s');",
                                task.getPublicKey(), task.getSecretKey()));
                    } else if ("S3".equalsIgnoreCase(task.getStorageType())) {
                        st.execute(String.format(Locale.ROOT,
                                "CREATE SECRET (TYPE s3, KEY_ID '%s', SECRET '%s', REGION '%s');",
                                task.getPublicKey(), task.getSecretKey(), task.getRegion()));
                    }
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to initialize Ducklake connector", e);
        }
    }

    void prepareSchema(String schema) {
        String sql = String.format(Locale.ROOT, "CREATE SCHEMA IF NOT EXISTS %s.%s;", catalogName, schema);
        execute(sql);
    }

    void prepareOrEvolveTable(String schema, String table, Schema embulkSchema) {
        if (!tableExists(schema, table)) {
            String cols = SchemaMapper.toCreateColumnsSql(embulkSchema);
            String sql = String.format(Locale.ROOT,
                    "CREATE TABLE IF NOT EXISTS %s.%s.%s (%s);",
                    catalogName, schema, table, cols);
            execute(sql);
        } else {
            List<String> existing = getTableColumns(schema, table);
            List<String> addCols = SchemaMapper.toAddColumnsSql(embulkSchema, existing);
            for (String add : addCols) {
                String sql = String.format(Locale.ROOT,
                        "ALTER TABLE %s.%s.%s ADD COLUMN %s;",
                        catalogName, schema, table, add);
                execute(sql);
            }
        }
    }

    void insertFromParquet(Path parquetFile, String schema, String table, Schema embulkSchema) {
        List<String> tableCols = getTableColumns(schema, table);
        String selectCols = SchemaMapper.toSelectColumnsSql(embulkSchema, tableCols);
        String sql = String.format(Locale.ROOT,
                "INSERT INTO %s.%s.%s SELECT %s FROM '%s';",
                catalogName, schema, table, selectCols, parquetFile.toUri().toString());
        execute(sql);
    }

    List<String> getTableColumns(String schema, String table) {
        String pragma = String.format(Locale.ROOT,
                "PRAGMA TABLE_INFO('%s.%s.%s');",
                catalogName, schema, table);
        List<String> cols = new ArrayList<>();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(pragma)) {
            while (rs.next()) {
                cols.add(rs.getString(2)); // name column
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to fetch table columns", e);
        }
        return cols;
    }

    boolean tableExists(String schema, String table) {
        String sql = String.format(Locale.ROOT,
                "SELECT COUNT(*) AS cnt FROM information_schema.tables WHERE table_schema = '%s' AND table_name = '%s';",
                schema, table);
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            if (rs.next()) {
                return rs.getLong(1) > 0;
            }
            return false;
        } catch (SQLException e) {
            throw new RuntimeException("Failed to check table existence", e);
        }
    }

    void close() {
        try {
            if (conn != null) conn.close();
        } catch (SQLException e) {
            // ignore
        }
    }

    private void execute(String sql) {
        try (Statement st = conn.createStatement()) {
            logger.info("Ducklake SQL: {}", sql);
            st.execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException("Ducklake SQL failed: " + sql, e);
        }
    }
}
