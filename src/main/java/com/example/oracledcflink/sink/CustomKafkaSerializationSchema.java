package com.example.oracledcflink.sink;

import com.alibaba.fastjson.JSONObject;
import com.example.oracledcflink.model.DataChangeInfo;
import org.apache.flink.streaming.connectors.kafka.KafkaSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;

public class CustomKafkaSerializationSchema implements KafkaSerializationSchema<DataChangeInfo> {

    private final String topic;

    public CustomKafkaSerializationSchema(String topic) {
        this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(DataChangeInfo dataChangeInfo, Long timestamp) {
        String json = JSONObject.toJSONString(dataChangeInfo);
        return new ProducerRecord<>(
                topic,
                null,
                json.getBytes(StandardCharsets.UTF_8)
        );
    }
}


