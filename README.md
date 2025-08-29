# Oracle CDC Flink Spring Boot Integration

这是一个基于Spring Boot集成Oracle Flink CDC的示例项目，旨在实现配置化的多数据源、多表同步任务，并支持Kafka作为数据下沉（Sink）目标，同时具备良好的扩展性。

## 项目特性

- **配置化管理**: 通过 `application.yml` 文件集中配置Kafka信息、Oracle数据库连接信息以及CDC同步任务的详细参数。
- **多数据源支持**: 允许配置多个Oracle数据源，每个数据源可以包含多个需要同步的表。
- **多表同步**: 支持为每个数据源配置多张表的CDC同步任务。
- **Kafka Sink**: 默认将CDC数据同步到Kafka，支持自定义Kafka Topic。
- **可扩展的Sink**: 预留了扩展接口，方便后续集成其他数据下沉目标（如Elasticsearch, HDFS等）。
- **REST API**: 提供简单的REST API用于查看已配置的CDC任务。

## 技术栈

- Spring Boot 2.x
- Apache Flink 1.13.x
- Flink Oracle CDC Connector 2.2.x
- Apache Kafka
- Maven

## 项目结构

```
oracle-cdc-flink-springboot
├── src
│   ├── main
│   │   ├── java
│   │   │   └── com
│   │   │       └── example
│   │   │           └── oracledcflink
│   │   │               ├── config        # 配置类，如FlinkCdcConfig, KafkaConfig
│   │   │               ├── controller    # REST API控制器
│   │   │               ├── model         # 数据模型，如DataChangeInfo
│   │   │               ├── service       # 核心业务逻辑，如FlinkCdcService
│   │   │               ├── sink          # 数据下沉接口及Kafka实现
│   │   │               ├── transform     # Flink数据转换逻辑
│   │   │               └── OracleCdcFlinkApplication.java # Spring Boot启动类
│   │   └── resources
│   │       └── application.yml # 应用程序配置文件
├── pom.xml # Maven项目配置文件
└── README.md # 项目说明文档
```

## 环境准备

1. **Java Development Kit (JDK)**: 推荐使用 JDK 8 或更高版本。
2. **Maven**: 构建项目。
3. **Oracle Database**: 确保Oracle数据库已开启归档模式（ARCHIVELOG mode）并配置了LogMiner或GoldenGate。
4. **Kafka**: 运行中的Kafka集群。
5. **Flink**: Flink环境（本项目中Flink作为库引入，无需独立部署Flink集群，但如果需要提交到远程集群，则需要相应配置）。

## 配置说明

编辑 `src/main/resources/application.yml` 文件，根据您的实际环境修改配置。

```yaml
spring:
  application:
    name: oracle-cdc-flink

flink:
  kafka:
    bootstrap-servers: 172.22.45.19:9092 # Kafka集群地址
    default-topic: flink_cdc_default_topic # 默认Kafka Topic
  cdc:
    tasks:
      - id: task1 # 任务唯一ID
        enabled: true # 是否启用该任务
        datasource:
          type: oracle
          hostname: 172.33.0.98 # Oracle数据库主机名/IP
          port: 30026 # Oracle数据库端口
          username: flinkuser # Oracle数据库用户名
          password: flinkpw # Oracle数据库密码
          database-name: helowin # Oracle数据库SID或服务名
        tables:
          - schema-name: FLINKUSER # Oracle数据库Schema名称
            table-name: CUSTOMERS # 需要同步的表名
            primary-keys: [CUSTOMER_ID] # 表的主键列表
            sink-topic: flink_customers_topic # 该表数据下沉到的Kafka Topic (可选，不填则使用default-topic)
          - schema-name: FLINKUSER
            table-name: PRODUCTS
            primary-keys: [PRODUCT_ID]
            sink-topic: flink_products_topic
      - id: task2
        enabled: false
        datasource:
          type: oracle
          hostname: 172.33.0.99
          port: 30027
          username: flinkuser2
          password: flinkpw2
          database-name: helowin2
        tables:
          - schema-name: FLINKUSER2
            table-name: ORDERS
            primary-keys: [ORDER_ID]
            sink-topic: flink_orders_topic
```

## 构建与运行

1. **构建项目**:

   ```bash
   cd oracle-cdc-flink-springboot
   mvn clean package
   ```

2. **运行项目**:

   ```bash
   java -jar target/oracle-cdc-flink-springboot-0.0.1-SNAPSHOT.jar
   ```

   或者通过Maven运行：

   ```bash
   mvn spring-boot:run
   ```

项目启动后，`FlinkCdcService` 会自动读取配置并启动所有 `enabled: true` 的CDC同步任务。

## REST API

- **获取所有CDC任务**: `GET /api/cdc/tasks`
- **根据ID获取CDC任务**: `GET /api/cdc/tasks/{id}`

## 扩展性

### 扩展新的Sink类型

1. **创建新的Sink实现类**: 实现 `com.example.oracledcflink.sink.CdcDataSink` 接口。
2. **修改 `FlinkCdcService`**: 在 `executeCdcTask` 方法中，根据配置的Sink类型动态选择并创建对应的Sink实例。

### 动态获取表结构

目前 `FlinkCdcService` 中 `buildCreateTableSql` 方法的列信息是硬编码的。在实际生产环境中，您可能需要实现一个功能，通过JDBC连接到Oracle数据库，动态查询表的Schema信息（列名、数据类型、主键等），然后动态构建 `CREATE TABLE` SQL语句。

## 注意事项

- Flink CDC连接器需要Oracle数据库开启归档模式并配置LogMiner或GoldenGate，确保Debezium能够正确读取redo log。
- Flink任务的并行度（`env.setParallelism(1)`）可以根据实际需求进行调整。
- `UpdateAfterMerger` 中的 `database` 和 `tableName` 目前是硬编码的示例值，未来可以考虑从Flink的Source或配置中动态获取。



