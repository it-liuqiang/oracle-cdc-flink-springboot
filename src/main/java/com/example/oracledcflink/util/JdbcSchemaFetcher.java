package com.example.oracledcflink.util;

import com.example.oracledcflink.config.FlinkCdcConfig;
import lombok.extern.slf4j.Slf4j;

import java.sql.*;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Slf4j
public class JdbcSchemaFetcher {

    public static Map<String, String> getTableSchema(FlinkCdcConfig.DatasourceConfig dsConfig, String schemaName, String tableName) {
        Map<String, String> columnDefinitions = new HashMap<>();
        String url = String.format("jdbc:oracle:thin:@%s:%s:%s", dsConfig.getHostname(), dsConfig.getPort(), dsConfig.getDatabaseName());

        try (Connection conn = DriverManager.getConnection(url, dsConfig.getUsername(), dsConfig.getPassword())) {
            DatabaseMetaData metaData = conn.getMetaData();
            ResultSet columns = metaData.getColumns(null, schemaName.toUpperCase(), tableName.toUpperCase(), null);

            while (columns.next()) {
                String columnName = columns.getString("COLUMN_NAME");
                int dataType = columns.getInt("DATA_TYPE");
                String typeName = columns.getString("TYPE_NAME");
                int columnSize = columns.getInt("COLUMN_SIZE");
                int decimalDigits = columns.getInt("DECIMAL_DIGITS");
                String isNullable = columns.getString("IS_NULLABLE");

                // Convert SQL type to Flink SQL type
                String flinkType = convertSqlTypeToFlinkType(dataType, typeName, columnSize, decimalDigits);
                columnDefinitions.put(columnName, flinkType + (isNullable.equals("NO") ? " NOT NULL" : ""));
            }
        } catch (SQLException e) {
            log.error("Failed to fetch schema for table {}.{}: {}", schemaName, tableName, e.getMessage(), e);
        }
        return columnDefinitions;
    }

    public static List<String> getPrimaryKeys(FlinkCdcConfig.DatasourceConfig dsConfig, String schemaName, String tableName) {
        List<String> primaryKeys = new ArrayList<>();
        String url = String.format("jdbc:oracle:thin:@%s:%s:%s", dsConfig.getHostname(), dsConfig.getPort(), dsConfig.getDatabaseName());

        try (Connection conn = DriverManager.getConnection(url, dsConfig.getUsername(), dsConfig.getPassword())) {
            DatabaseMetaData metaData = conn.getMetaData();
            ResultSet primaryKeyResultSet = metaData.getPrimaryKeys(null, schemaName.toUpperCase(), tableName.toUpperCase());

            while (primaryKeyResultSet.next()) {
                primaryKeys.add(primaryKeyResultSet.getString("COLUMN_NAME"));
            }
        } catch (SQLException e) {
            log.error("Failed to fetch primary keys for table {}.{}: {}", schemaName, tableName, e.getMessage(), e);
        }
        return primaryKeys;
    }

    private static String convertSqlTypeToFlinkType(int sqlType, String typeName, int columnSize, int decimalDigits) {
        switch (sqlType) {
            case Types.VARCHAR:
            case Types.NVARCHAR:
            case Types.CHAR:
            case Types.NCHAR:
            case Types.CLOB:
                return "STRING";
            case Types.INTEGER:
            case Types.SMALLINT:
            case Types.TINYINT:
                return "INT";
            case Types.BIGINT:
                return "BIGINT";
            case Types.FLOAT:
            case Types.REAL:
            case Types.DOUBLE:
                return "DOUBLE";
            case Types.DECIMAL:
            case Types.NUMERIC:
                if (decimalDigits > 0) {
                    return String.format("DECIMAL(%d, %d)",
                            columnSize > 0 ? columnSize : 38,
                            decimalDigits);
                } else {
                    if (columnSize > 0 && columnSize <= 19) {
                        return "BIGINT";
                    } else {
                        return String.format("DECIMAL(%d)", columnSize > 0 ? columnSize : 38);
                    }
                }
//                if (decimalDigits > 0) {
//                    return String.format("DECIMAL(%d, %d)", columnSize, decimalDigits);
//                } else {
//                    return String.format("DECIMAL(%d)", columnSize);
//                }
            case Types.DATE:
                return "DATE";
            case Types.TIME:
                return "TIME";
            case Types.TIMESTAMP:
                return "TIMESTAMP";
            case Types.BOOLEAN:
                return "BOOLEAN";
            case Types.BLOB:
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY:
                return "BYTES";
            default:
                log.warn("Unsupported SQL type: {} ({}), mapping to STRING", sqlType, typeName);
                return "STRING";
        }
    }
}