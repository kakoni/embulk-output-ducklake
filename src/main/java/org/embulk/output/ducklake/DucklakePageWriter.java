package org.embulk.output.ducklake;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
// no Hadoop deps; use Parquet OutputFile
import org.embulk.config.TaskReport;
import org.embulk.spi.Column;
import org.embulk.spi.Page;
import org.embulk.spi.PageReader;
import org.embulk.spi.SchemaConfigException;
import org.embulk.spi.TransactionalPageOutput;
import org.embulk.spi.Exec;
import org.embulk.spi.type.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class DucklakePageWriter implements TransactionalPageOutput {
    private static final Logger logger = LoggerFactory.getLogger(DucklakePageWriter.class);

    private final DucklakeOutputPlugin.PluginTask task;
    private final org.embulk.spi.Schema embulkSchema;
    private final int taskIndex;
    private final PageReader reader;
    private final Schema avroSchema;
    private final int batchSize;
    private final Path tempDir;

    private List<GenericRecord> recordBatch;
    private final DucklakeConnector connector;
    private final SchemaMapper schemaMapper;
    private final AtomicLong recordCount = new AtomicLong(0);
    private final AtomicLong errorCount = new AtomicLong(0);
    private long lastProgressLog = 0;
    private long startTime;

    DucklakePageWriter(DucklakeOutputPlugin.PluginTask task, org.embulk.spi.Schema schema, int taskIndex) {
        this.task = task;
        this.embulkSchema = schema;
        this.taskIndex = taskIndex;
        this.reader = Exec.getPageReader(schema);
        this.schemaMapper = new SchemaMapper();
        this.avroSchema = schemaMapper.toAvroSchema(schema);
        this.batchSize = task.getMaxBatchSize();
        this.tempDir = Paths.get(task.getTempFileDir());
        this.recordBatch = new ArrayList<>(Math.min(batchSize, 10000));
        try {
            Files.createDirectories(tempDir);
        } catch (IOException e) {
            throw new RuntimeException("Failed to create temp directory: " + tempDir, e);
        }
        this.connector = new DucklakeConnector(task);
        this.connector.connect();
        // Prepare schema and table
        String targetSchema = task.getTargetSchema().orElse(DefaultSchemas.defaultFor(task.getCatalogType()));
        String targetTable = task.getTargetTable();
        this.connector.prepareSchema(targetSchema);
        this.connector.prepareOrEvolveTable(targetSchema, targetTable, schema);
        this.startTime = System.currentTimeMillis();
    }

    @Override
    public void add(Page page) {
        reader.setPage(page);
        while (reader.nextRecord()) {
            GenericRecord record = toAvroRecord();
            recordBatch.add(record);
            if (recordBatch.size() >= batchSize) {
                flushBatch();
            }
            logProgressIfNeeded();
        }
    }

    @Override
    public void finish() {
        if (!recordBatch.isEmpty()) {
            flushBatch();
        }
        connector.close();
    }

    @Override
    public void close() {
        // no-op
    }

    @Override
    public void abort() {
        try {
            connector.close();
        } catch (Exception ignored) {
        }
    }

    @Override
    public TaskReport commit() {
        return org.embulk.spi.Exec.newTaskReport();
    }

    private void flushBatch() {
        if (recordBatch.isEmpty()) {
            return;
        }
        Path file = tempFilePath();
        writeParquetBatch(file);

        String targetSchema = task.getTargetSchema().orElse(DefaultSchemas.defaultFor(task.getCatalogType()));
        String targetTable = task.getTargetTable();
        connector.insertFromParquet(file, targetSchema, targetTable, embulkSchema);

        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            logger.warn("Failed to delete temp file {}: {}", file, e.getMessage());
        }
        recordBatch = new ArrayList<>(Math.min(batchSize, 10000));
    }

    private Path tempFilePath() {
        String ts = DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss").withZone(ZoneOffset.UTC).format(Instant.now());
        String name = String.format("task%d_%s_%05d.parquet", taskIndex, ts, System.nanoTime() % 100000);
        return tempDir.resolve(name);
    }

    private void writeParquetBatch(Path file) {
        CompressionCodecName codec = CompressionCodecName.valueOf(task.getCompression().toUpperCase());
        try (ParquetWriter<GenericRecord> writer = AvroParquetWriter.<GenericRecord>builder(new LocalOutputFile(file))
                .withSchema(avroSchema)
                .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                .withCompressionCodec(codec)
                .withRowGroupSize(task.getRowGroupSize())
                .withPageSize(task.getPageSize())
                .withDictionaryEncoding(task.getDictionaryEncoding())
                .withValidation(task.getValidation())
                .build()) {
            for (GenericRecord r : recordBatch) {
                writer.write(r);
                recordCount.incrementAndGet();
            }
            recordBatch.clear();
        } catch (IOException e) {
            throw new RuntimeException("Failed to write parquet file: " + file, e);
        }
    }

    private GenericRecord toAvroRecord() {
        GenericRecord record = new GenericData.Record(avroSchema);
        for (Column c : embulkSchema.getColumns()) {
            String name = c.getName();
            try {
                if (c.getType().equals(Types.BOOLEAN)) {
                    record.put(name, reader.isNull(c) ? null : reader.getBoolean(c));
                } else if (c.getType().equals(Types.LONG)) {
                    record.put(name, reader.isNull(c) ? null : reader.getLong(c));
                } else if (c.getType().equals(Types.DOUBLE)) {
                    record.put(name, reader.isNull(c) ? null : reader.getDouble(c));
                } else if (c.getType().equals(Types.STRING)) {
                    record.put(name, reader.isNull(c) ? null : reader.getString(c));
                } else if (c.getType().equals(Types.TIMESTAMP)) {
                    if (reader.isNull(c)) {
                        record.put(name, null);
                    } else {
                        Instant inst = reader.getTimestampInstant(c);
                        long micros = inst.getEpochSecond() * 1_000_000L + (inst.getNano() / 1_000);
                        record.put(name, micros);
                    }
                } else if (c.getType().equals(Types.JSON)) {
                    record.put(name, reader.isNull(c) ? null : reader.getJson(c).toJson());
                } else {
                    throw new SchemaConfigException("Unsupported column type: " + c.getType());
                }
            } catch (Exception e) {
                errorCount.incrementAndGet();
                record.put(name, null);
            }
        }
        return record;
    }

    private void logProgressIfNeeded() {
        long current = recordCount.get();
        if (current - lastProgressLog >= task.getProgressLogInterval()) {
            long elapsed = System.currentTimeMillis() - startTime;
            double rps = (elapsed > 0) ? (current * 1000.0) / elapsed : 0.0;
            logger.info("Task {}: Written {} records ({} records/sec)", taskIndex, current, String.format("%.2f", rps));
            lastProgressLog = current;
        }
    }
}
