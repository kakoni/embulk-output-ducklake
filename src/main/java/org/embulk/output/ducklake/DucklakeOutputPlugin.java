package org.embulk.output.ducklake;

import java.util.List;
import org.embulk.util.config.Config;
import org.embulk.util.config.ConfigDefault;
import org.embulk.util.config.ConfigMapper;
import org.embulk.util.config.ConfigMapperFactory;
import org.embulk.util.config.Task;
import org.embulk.util.config.TaskMapper;
import org.embulk.util.config.modules.ZoneIdModule;
import org.embulk.config.ConfigDiff;
import org.embulk.config.ConfigSource;
import org.embulk.config.TaskReport;
import org.embulk.config.TaskSource;
import org.embulk.spi.Exec;
import org.embulk.spi.OutputPlugin;
import org.embulk.spi.PageOutput;
import org.embulk.spi.Schema;
import org.embulk.spi.TransactionalPageOutput;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DucklakeOutputPlugin implements OutputPlugin {

    private static final Logger logger = LoggerFactory.getLogger(DucklakeOutputPlugin.class);
    protected static final ConfigMapperFactory CONFIG_MAPPER_FACTORY =
        ConfigMapperFactory.builder()
            .addDefaultModules()
            .addModule(ZoneIdModule.withLegacyNames())
            .build();

    protected static final ConfigMapper CONFIG_MAPPER =
        CONFIG_MAPPER_FACTORY.createConfigMapper();

    protected static final TaskMapper TASK_MAPPER =
        CONFIG_MAPPER_FACTORY.createTaskMapper();


    public interface PluginTask extends Task {
        @Config("catalog_url")
        String getCatalogUrl();

        @Config("data_path")
        String getDataPath();

        @Config("catalog_type")
        @ConfigDefault("\"postgres\"")
        String getCatalogType();

        @Config("meta_schema")
        @ConfigDefault("null")
        java.util.Optional<String> getMetaSchema();

        @Config("storage_type")
        @ConfigDefault("\"local\"")
        String getStorageType();

        @Config("public_key")
        @ConfigDefault("null")
        java.util.Optional<String> getPublicKey();

        @Config("secret_key")
        @ConfigDefault("null")
        java.util.Optional<String> getSecretKey();

        @Config("region")
        @ConfigDefault("null")
        java.util.Optional<String> getRegion();

        @Config("temp_file_dir")
        @ConfigDefault("\"temp_files/\"")
        String getTempFileDir();

        @Config("max_batch_size")
        @ConfigDefault("10000")
        int getMaxBatchSize();

        @Config("ducklake_max_retry_count")
        @ConfigDefault("100")
        int getDucklakeMaxRetryCount();

        // Parquet writer tuning options (modeled after ParquetOutputPlugin)
        @Config("compression")
        @ConfigDefault("\"SNAPPY\"")
        String getCompression();

        @Config("row_group_size")
        @ConfigDefault("134217728") // 128MB
        int getRowGroupSize();

        @Config("page_size")
        @ConfigDefault("1048576") // 1MB
        int getPageSize();

        @Config("dictionary_encoding")
        @ConfigDefault("true")
        boolean getDictionaryEncoding();

        @Config("validation")
        @ConfigDefault("false")
        boolean getValidation();

        @Config("progress_log_interval")
        @ConfigDefault("10000")
        int getProgressLogInterval();

        // Explicit target naming
        @Config("target_schema")
        @ConfigDefault("null")
        java.util.Optional<String> getTargetSchema();

        @Config("target_table")
        String getTargetTable();

    }

    @Override
    public ConfigDiff transaction(ConfigSource config, Schema schema, int taskCount, Control control) {
        final PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
        validate(task);
        control.run(task.toTaskSource());
        return CONFIG_MAPPER_FACTORY.newConfigDiff();
    }

    @Override
    public ConfigDiff resume(TaskSource taskSource, Schema schema, int taskCount, Control control) {
        throw new UnsupportedOperationException("embulk-output-parquet does not support resuming");
    }

    @Override
    public void cleanup(TaskSource taskSource, Schema schema, int taskCount,
                java.util.List<TaskReport> successTaskReports) {
        // Log summary statistics
        long totalRecords = successTaskReports.stream()
            .mapToLong(report -> report.get(Long.class, "records", 0L))
            .sum();
        logger.info("Successfully wrote {} total records across {} tasks", totalRecords, taskCount);
    }    

    @Override
    public TransactionalPageOutput open(TaskSource taskSource, Schema schema, int taskIndex) {
        final PluginTask task = TASK_MAPPER.map(taskSource, PluginTask.class);        
        return new DucklakePageWriter(task, schema, taskIndex);
    }

    private void validate(PluginTask task) {
        if (task.getCatalogUrl() == null || task.getCatalogUrl().isEmpty()) {
            throw new IllegalArgumentException("catalog_url is required");
        }
        if (task.getDataPath() == null || task.getDataPath().isEmpty()) {
            throw new IllegalArgumentException("data_path is required");
        }
        if (task.getTargetTable() == null || task.getTargetTable().isEmpty()) {
            throw new IllegalArgumentException("target_table is required");
        }
        if (task.getPublicKey().isPresent() ^ task.getSecretKey().isPresent()) {
            throw new IllegalArgumentException("public_key and secret_key must be set together");
        }
        if ("S3".equalsIgnoreCase(task.getStorageType())
                && task.getPublicKey().isPresent()
                && !task.getRegion().isPresent()) {
            throw new IllegalArgumentException("region is required for S3 when credentials are provided");
        }
    }
}
