package com.example.oracledcflink.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.io.Serializable;
import java.util.List;

@Data
@Component
@ConfigurationProperties(prefix = "flink.cdc")
public class FlinkCdcConfig implements Serializable {
    private List<CdcTaskConfig> tasks;

    @Data
    public static class CdcTaskConfig implements Serializable {
        private String id;
        private boolean enabled;
        private DatasourceConfig datasource;
        private List<TableConfig> tables;
    }

    @Data
    public static class DatasourceConfig implements Serializable {
        private String type;

        private String country;
        private String source;

        private String hostname;
        private String port;
        private String username;
        private String password;
        private String databaseName;
    }

    @Data
    public static class TableConfig implements Serializable  {
        private String schemaName;
        private String tableName;
        private List<String> primaryKeys;
        private String sinkTopic;
    }
}


