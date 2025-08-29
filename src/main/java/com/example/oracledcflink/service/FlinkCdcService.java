package com.example.oracledcflink.service;

import com.example.oracledcflink.config.FlinkCdcConfig;
import com.example.oracledcflink.config.KafkaConfig;
import com.example.oracledcflink.model.DataChangeInfo;
import com.example.oracledcflink.sink.CustomKafkaSerializationSchema;
import com.example.oracledcflink.transform.UpdateAfterMerger;
import com.example.oracledcflink.util.JdbcSchemaFetcher;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.util.Properties;
import java.util.Objects;
import java.util.Map;
import java.util.List;
import java.util.stream.Collectors;

@Service
@Slf4j
public class FlinkCdcService {

    @Autowired
    private FlinkCdcConfig flinkCdcConfig;

    @Autowired
    private KafkaConfig kafkaConfig;

    @PostConstruct
    public void startCdcTasks() {
        if (flinkCdcConfig.getTasks() == null || flinkCdcConfig.getTasks().isEmpty()) {
            log.warn("No Flink CDC tasks configured.");
            return;
        }

        for (FlinkCdcConfig.CdcTaskConfig taskConfig : flinkCdcConfig.getTasks()) {
            if (taskConfig.isEnabled()) {
                new Thread(() -> {
                    try {
                        executeCdcTask(taskConfig);
                    } catch (Exception e) {
                        log.error("Error executing Flink CDC task {}: {}", taskConfig.getId(), e.getMessage(), e);
                    }
                }, "Flink-CDC-Task-" + taskConfig.getId()).start();
            } else {
                log.info("Flink CDC task {} is disabled.", taskConfig.getId());
            }
        }
    }

    private void executeCdcTask(FlinkCdcConfig.CdcTaskConfig taskConfig) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); // 可配置
        env.disableOperatorChaining();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers", kafkaConfig.getBootstrapServers());

        for (FlinkCdcConfig.TableConfig tableConfig : taskConfig.getTables()) {
            // 动态获取表结构和主键
            Map<String, String> columnDefinitions = JdbcSchemaFetcher.getTableSchema(taskConfig.getDatasource(), tableConfig.getSchemaName(), tableConfig.getTableName());
            List<String> primaryKeys = JdbcSchemaFetcher.getPrimaryKeys(taskConfig.getDatasource(), tableConfig.getSchemaName(), tableConfig.getTableName());

            // 更新tableConfig中的primaryKeys，如果配置中没有指定
            if (tableConfig.getPrimaryKeys() == null || tableConfig.getPrimaryKeys().isEmpty()) {
                tableConfig.setPrimaryKeys(primaryKeys);
            }

            String createTableSql = buildCreateTableSql(taskConfig.getDatasource(), tableConfig, columnDefinitions);
            log.info("Executing SQL for task {}:\n{}", taskConfig.getId(), createTableSql);
            tableEnv.executeSql(createTableSql);

            Table resultTable = tableEnv.sqlQuery("SELECT * FROM `" + tableConfig.getTableName() + "`");
            TableSchema schema = resultTable.getSchema();
            final String[] fieldNames = schema.getFieldNames(); // Make fieldNames final
            final FlinkCdcConfig.TableConfig currentTableConfig = tableConfig; // Make tableConfig effectively final

            DataStream<Row> changelogStream = tableEnv.toChangelogStream(resultTable);
            DataStream<DataChangeInfo> dataStream = changelogStream
                    .keyBy(new KeySelector<Row, String>() {
                        @Override
                        public String getKey(Row row) throws Exception {
                            // 使用主键作为key，支持多主键
                            StringBuilder keyBuilder = new StringBuilder();
                            for (String pk : currentTableConfig.getPrimaryKeys()) {
                                int idx = -1;
                                for (int i = 0; i < fieldNames.length; i++) {
                                    if (fieldNames[i].equalsIgnoreCase(pk)) {
                                        idx = i;
                                        break;
                                    }
                                }
                                if (idx != -1) {
                                    keyBuilder.append(row.getField(idx)).append("_");
                                }
                            }
                            return keyBuilder.toString();
                        }
                    })
                    .map(new UpdateAfterMerger(fieldNames,taskConfig.getDatasource(),tableConfig))
                    .filter(Objects::nonNull);

            // TODO: 支持扩展到其他sink
            FlinkKafkaProducer<DataChangeInfo> kafkaProducer = new FlinkKafkaProducer<>(
                    currentTableConfig.getSinkTopic() != null ? currentTableConfig.getSinkTopic() : kafkaConfig.getDefaultTopic(),
                    new CustomKafkaSerializationSchema(currentTableConfig.getSinkTopic() != null ? currentTableConfig.getSinkTopic() : kafkaConfig.getDefaultTopic()),
                    kafkaProps,
                    FlinkKafkaProducer.Semantic.AT_LEAST_ONCE
            );
            dataStream.addSink(kafkaProducer);
        }

        env.execute("Oracle CDC -> Kafka - " + taskConfig.getId());
    }

    private String buildCreateTableSql(FlinkCdcConfig.DatasourceConfig dsConfig, FlinkCdcConfig.TableConfig tableConfig, Map<String, String> columnDefinitions) {
        StringBuilder columnsSql = new StringBuilder();
        if (columnDefinitions != null && !columnDefinitions.isEmpty()) {
            columnsSql.append(columnDefinitions.entrySet().stream()
                    .map(entry -> "     " + entry.getKey() + " " + entry.getValue())
                    .collect(Collectors.joining(",\n")));
        } else {
            // Fallback if schema fetching fails or returns empty
            log.warn("Could not fetch schema for table {}.{}. Using default columns.", tableConfig.getSchemaName(), tableConfig.getTableName());
            columnsSql.append("     ID INT NOT NULL, NAME STRING"); // Default columns
        }

        StringBuilder primaryKeysSql = new StringBuilder();
        if (tableConfig.getPrimaryKeys() != null && !tableConfig.getPrimaryKeys().isEmpty()) {
            primaryKeysSql.append("PRIMARY KEY(");
            primaryKeysSql.append(String.join(", ", tableConfig.getPrimaryKeys()));
            primaryKeysSql.append(") NOT ENFORCED");
        }

        return "CREATE TABLE `" + tableConfig.getTableName() + "` (\n" +
                columnsSql.toString() + ",\n" +
                (primaryKeysSql.length() > 0 ? primaryKeysSql.toString() + "\n" : "") +
                ") WITH (\n" +
                "     'connector' = 'oracle-cdc',\n" +
                "     'hostname' = '" + dsConfig.getHostname() + "',\n" +
                "     'port' = '" + dsConfig.getPort() + "',\n" +
                "     'username' = '" + dsConfig.getUsername() + "',\n" +
                "     'password' = '" + dsConfig.getPassword() + "',\n" +
                "     'database-name' = '" + dsConfig.getDatabaseName() + "',\n" +
                "     'schema-name' = '" + tableConfig.getSchemaName() + "',\n" +
                "     'table-name' = '" + tableConfig.getTableName() + "',\n" +
                "     'debezium.log.mining.continuous.mine' = 'true',\n" +
                "     'debezium.log.mining.strategy' = 'online_catalog',\n" +
                "     'debezium.database.tablename.case.insensitive' = 'false',\n" +
                "     'scan.startup.mode' = 'latest-offset'\n" +
                ")";
    }
}