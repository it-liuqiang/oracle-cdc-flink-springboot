package com.example.oracledcflink.sink;

import com.example.oracledcflink.model.DataChangeInfo;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;

public interface CdcDataSink extends SinkFunction<DataChangeInfo> {
    // 可以定义一些通用的初始化方法或者配置方法
}


