package org.embulk.output.ducklake;

import org.embulk.spi.Schema;

class TargetNaming {
    static String resolveTargetSchema(DucklakeOutputPlugin.PluginTask task, Schema schema) {
        if (task.getDefaultTargetSchema() != null && !task.getDefaultTargetSchema().isEmpty()) {
            return task.getDefaultTargetSchema();
        }
        // Infer from table name pattern: schema-table or catalog-schema-table
        String table = resolveTargetTable(schema);
        // If schema prefix is present in table name using '-', split it
        // Embulk output plugins usually get a per-table config; for prototype, default to "public"
        String inferred = "public";
        if (task.getTargetSchemaPrefix() != null && !task.getTargetSchemaPrefix().isEmpty()) {
            return task.getTargetSchemaPrefix() + '_' + inferred;
        }
        return inferred;
    }

    static String resolveTargetTable(Schema schema) {
        // Embulk doesn't carry table name in Schema; real plugins get it from config.
        // For prototype, use a fixed table name.
        return "embulk_output";
    }
}

