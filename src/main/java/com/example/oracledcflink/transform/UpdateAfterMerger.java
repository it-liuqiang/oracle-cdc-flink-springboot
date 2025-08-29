package com.example.oracledcflink.transform;

import com.alibaba.fastjson.JSONObject;
import com.example.oracledcflink.config.FlinkCdcConfig;
import com.example.oracledcflink.model.DataChangeInfo;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

public class UpdateAfterMerger extends RichMapFunction<Row, DataChangeInfo> {

    private transient ValueState<Row> beforeState;
    private final String[] fieldNames;
    private final FlinkCdcConfig.TableConfig tableConfig;
    private final FlinkCdcConfig.DatasourceConfig datasource;


    public UpdateAfterMerger(String[] fieldNames, FlinkCdcConfig.DatasourceConfig datasource, FlinkCdcConfig.TableConfig tableConfig) {
        this.fieldNames = fieldNames;
        this.tableConfig = tableConfig;
        this.datasource = datasource;
    }

    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<Row> descriptor =
                new ValueStateDescriptor<>("beforeState", TypeInformation.of(Row.class));
        beforeState = getRuntimeContext().getState(descriptor);
    }

    @Override
    public DataChangeInfo map(Row row) throws Exception {
        DataChangeInfo info = new DataChangeInfo();
        RowKind kind = row.getKind();

        switch (kind) {
            case INSERT:
                info.setEventType(DataChangeInfo.EventType.INSERT);
                info.setBeforeData(null);
                info.setAfterData(rowToJson(row, fieldNames));
                break;

            case UPDATE_BEFORE:
                beforeState.update(row);
                return null;

            case UPDATE_AFTER:
                Row before = beforeState.value();
                info.setEventType(DataChangeInfo.EventType.UPDATE);
                info.setBeforeData(before != null ? rowToJson(before, fieldNames) : null);
                info.setAfterData(rowToJson(row, fieldNames));
                beforeState.clear();
                break;

            case DELETE:
                info.setEventType(DataChangeInfo.EventType.DELETE);
                info.setBeforeData(rowToJson(row, fieldNames));
                info.setAfterData(null);
                break;

            default:
                return null;
        }

        // TODO: 这些信息需要从配置中获取或动态解析
        info.setDatabase(datasource.getDatabaseName()); // 示例值
        info.setTableName(tableConfig.getTableName()); // 示例值
        info.setSchemaName(tableConfig.getSchemaName()); // 示例值

        info.setCountry(datasource.getCountry());
        info.setSource(datasource.getSource());

        info.setScn(null);
        info.setChangeTime(System.currentTimeMillis());
        System.out.println(" DataChangeInfo: " + JSONObject.toJSONString(info));
        return info;
    }

    private static JSONObject rowToJson(Row row, String[] fieldNames) {
        JSONObject json = new JSONObject();
        for (int i = 0; i < row.getArity(); i++) {
            json.put(fieldNames[i], row.getField(i));
        }
        return json;
    }
}


