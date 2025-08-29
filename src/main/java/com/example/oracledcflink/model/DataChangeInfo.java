package com.example.oracledcflink.model;

import com.alibaba.fastjson.JSONObject;
import lombok.Data;

import java.io.Serializable;

@Data
public class DataChangeInfo implements Serializable {
    private EventType eventType;
    private JSONObject beforeData;
    private JSONObject afterData;
    private String database;
    private String tableName;
    private Long scn;
    private Long changeTime;

    private String schemaName;
    private String source;
    private String country;

    public enum EventType {
        INSERT,
        UPDATE,
        DELETE
    }
}



