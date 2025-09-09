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
            try {
                Class.forName("org.duckdb.DuckDBDriver");
            } catch (ClassNotFoundException cnfe) {
                throw new RuntimeException(
                    "DuckDB JDBC driver not found. Ensure org.duckdb:duckdb_jdbc is on the runtime classpath of the Embulk plugin.",
                    cnfe
                );
            }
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
                    task.getMetaSchema().ifPresent(ms -> params.add("META_SCHEMA '" + ms + "'"));
                    attach = String.format(Locale.ROOT,
                            "ATTACH 'ducklake:%s:%s' AS %s (%s);",
                            task.getCatalogType(), task.getCatalogUrl(), catalogName, params);
                }
                st.execute(attach);

                // Optional secret for GCS/S3
                if (task.getPublicKey().isPresent() && task.getSecretKey().isPresent()) {
                    if ("GCS".equalsIgnoreCase(task.getStorageType())) {
                        st.execute(String.format(Locale.ROOT,
                                "CREATE SECRET (TYPE gcs, KEY_ID '%s', SECRET '%s');",
                                task.getPublicKey().get(), task.getSecretKey().get()));
                    } else if ("S3".equalsIgnoreCase(task.getStorageType())) {
                        st.execute(String.format(Locale.ROOT,
                                "CREATE SECRET (TYPE s3, KEY_ID '%s', SECRET '%s', REGION '%s');",
                                task.getPublicKey().get(), task.getSecretKey().get(), task.getRegion().orElse("")));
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
        List<TableColumn> tableCols = getTableColumnsWithTypes(schema, table);
        String selectCols = SchemaMapper.toSelectColumnsSqlWithCasts(embulkSchema, tableCols);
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

    List<TableColumn> getTableColumnsWithTypes(String schema, String table) {
        String pragma = String.format(Locale.ROOT,
                "PRAGMA TABLE_INFO('%s.%s.%s');",
                catalogName, schema, table);
        List<TableColumn> cols = new ArrayList<>();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(pragma)) {
            while (rs.next()) {
                String name = rs.getString(2);
                String type = rs.getString(3); // declared type
                cols.add(new TableColumn(name, type));
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to fetch table columns with types", e);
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

    static final class TableColumn {
        final String name;
        final String type;
        TableColumn(String name, String type) { this.name = name; this.type = type; }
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
