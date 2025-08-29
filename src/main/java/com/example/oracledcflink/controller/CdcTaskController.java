package com.example.oracledcflink.controller;

import com.example.oracledcflink.config.FlinkCdcConfig;
import com.example.oracledcflink.service.FlinkCdcService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/cdc/tasks")
public class CdcTaskController {

    @Autowired
    private FlinkCdcConfig flinkCdcConfig;

    @Autowired
    private FlinkCdcService flinkCdcService;

    @GetMapping
    public List<FlinkCdcConfig.CdcTaskConfig> getAllTasks() {
        return flinkCdcConfig.getTasks();
    }

    @GetMapping("/{id}")
    public FlinkCdcConfig.CdcTaskConfig getTaskById(@PathVariable String id) {
        return flinkCdcConfig.getTasks().stream()
                .filter(task -> task.getId().equals(id))
                .findFirst()
                .orElse(null);
    }

    // TODO: 实现启动/停止/修改任务的接口，这需要更复杂的任务管理逻辑，例如使用Flink的JobManager API
    // 目前FlinkCdcService是在应用启动时自动启动所有enabled的任务
    // 如果要通过API控制，需要修改FlinkCdcService的实现，使其能够动态提交和取消Flink Job
}


