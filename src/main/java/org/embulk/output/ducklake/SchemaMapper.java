package org.embulk.output.ducklake;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.embulk.spi.Column;
import org.embulk.spi.SchemaConfigException;
import org.embulk.spi.type.Types;

class SchemaMapper {

    Schema toAvroSchema(org.embulk.spi.Schema embulkSchema) {
        List<Schema.Field> fields = new ArrayList<>();
        for (Column c : embulkSchema.getColumns()) {
            Schema fieldSchema;
            if (c.getType().equals(Types.BOOLEAN)) {
                fieldSchema = nullable(Schema.create(Schema.Type.BOOLEAN));
            } else if (c.getType().equals(Types.LONG)) {
                fieldSchema = nullable(Schema.create(Schema.Type.LONG));
            } else if (c.getType().equals(Types.DOUBLE)) {
                fieldSchema = nullable(Schema.create(Schema.Type.DOUBLE));
            } else if (c.getType().equals(Types.STRING)) {
                fieldSchema = nullable(Schema.create(Schema.Type.STRING));
            } else if (c.getType().equals(Types.TIMESTAMP)) {
                Schema base = Schema.create(Schema.Type.LONG);
                fieldSchema = nullable(LogicalTypes.timestampMicros().addToSchema(base));
            } else if (c.getType().equals(Types.JSON)) {
                fieldSchema = nullable(Schema.create(Schema.Type.STRING));
            } else {
                throw new SchemaConfigException("Unsupported column type for Avro: " + c.getType());
            }
            fields.add(new Schema.Field(c.getName(), fieldSchema, null, Schema.Field.NULL_DEFAULT_VALUE));
        }
        Schema rec = Schema.createRecord("record", null, null, false);
        rec.setFields(fields);
        return rec;
    }

    static String toCreateColumnsSql(org.embulk.spi.Schema embulkSchema) {
        StringBuilder sb = new StringBuilder();
        boolean first = true;
        for (Column c : embulkSchema.getColumns()) {
            if (!first) sb.append(", ");
            first = false;
            sb.append('"').append(c.getName()).append('"').append(' ').append(toDucklakeSqlType(c));
        }
        return sb.toString();
    }

    static List<String> toAddColumnsSql(org.embulk.spi.Schema embulkSchema, List<String> existing) {
        Set<String> exists = new HashSet<>(existing);
        List<String> adds = new ArrayList<>();
        for (Column c : embulkSchema.getColumns()) {
            if (!exists.contains(c.getName())) {
                adds.add('"' + c.getName() + '"' + ' ' + toDucklakeSqlType(c));
            }
        }
        return adds;
    }

    static String toSelectColumnsSql(org.embulk.spi.Schema embulkSchema, List<String> tableColumns) {
        // Order by table columns; if not in file, use NULL
        Map<String, Column> byName = new HashMap<>();
        for (Column c : embulkSchema.getColumns()) {
            byName.put(c.getName(), c);
        }
        StringBuilder sb = new StringBuilder();
        boolean first = true;
        for (String col : tableColumns) {
            if (!first) sb.append(", ");
            first = false;
            if (byName.containsKey(col)) {
                sb.append('"').append(col).append('"');
            } else {
                sb.append("NULL");
            }
        }
        return sb.toString();
    }

    private static String toDucklakeSqlType(Column c) {
        if (c.getType().equals(Types.BOOLEAN)) {
            return "BOOLEAN";
        } else if (c.getType().equals(Types.LONG)) {
            return "BIGINT";
        } else if (c.getType().equals(Types.DOUBLE)) {
            return "DOUBLE";
        } else if (c.getType().equals(Types.STRING)) {
            return "VARCHAR";
        } else if (c.getType().equals(Types.TIMESTAMP)) {
            return "TIMESTAMP";
        } else if (c.getType().equals(Types.JSON)) {
            return "JSON";
        }
        throw new SchemaConfigException("Unsupported column type for Ducklake: " + c.getType());
    }

    private static Schema nullable(Schema base) {
        List<Schema> types = new ArrayList<>();
        types.add(Schema.create(Schema.Type.NULL));
        types.add(base);
        return Schema.createUnion(types);
    }
}

