# Lakehouse Project — 股票实时行情数据湖仓

基于 Alpaca 实时行情的本科毕业设计项目：实时采集 → 消息队列 → 流式处理 → 数据湖 → 离线分析 → 查询服务 → 可视化。

> 本文档只记录**已实际验证**的状态；未验证部分单独列出，避免把“计划”当成“已完成”。

## 1. 目标链路

```
Alpaca WebSocket → Python → Kafka → Flink → Iceberg/MinIO
                                              ↓
                              Spark SQL 分析 → Doris → Spring Boot API → Vue/ECharts
```

## 2. 技术栈与运行环境

| 组件 | 版本 / 说明 |
| --- | --- |
| 操作系统 | Windows 11 + Docker Desktop（Docker Compose） |
| Python | `C:\Users\29390\anaconda3\python.exe`（3.13.9） |
| Kafka | `apache/kafka:4.1.1`，KRaft 单节点，无 ZooKeeper |
| Flink | `apache/flink:1.20.5-java17`，1 JobManager + 1 TaskManager（2 slots） |
| Spark | `marcionicolau/spark-iceberg:latest` |
| Iceberg Catalog | `apache/iceberg-rest-fixture`（REST） |
| 对象存储 | MinIO |
| 数据库 | PostgreSQL 15（运行中）；MySQL 8.0（容器已停止） |
| 待接入 | Apache Doris、Vue + ECharts |
| 本机工具 | Maven 3.9.10、JDK 24（仅用于本地构建，Flink 运行时为 Java 17） |

## 3. 当前状态

### 3.1 已验证

- Alpaca WebSocket 连接与认证成功。
- 测试模式订阅 `FAKEPACA` 可产生消息；真实模式可成功订阅 `AAPL`、`MSFT`、`NVDA`、`SPY`。
- Kafka 主题 `stock-quotes` 存在，3 个分区，当前共 16 条消息（分区 0/1/2 = 7/4/5），内容均为 `mode=test` 的测试数据。
- Flink 集群正常：REST 返回 1 个 TaskManager、2 个 slots、当前 0 个作业。
- Flink 容器内可解析 `kafka` 主机并连通 `kafka:29092`（TCP 通）。
- MinIO、Iceberg REST、Spark-Iceberg、PostgreSQL 容器均在运行。

### 3.2 未验证 / 待完成

- **真实行情是否持续写入 Kafka**：最近一次测试时美股休市，需要在交易时段复验。
- **Flink 无法消费 Kafka**：镜像 `/opt/flink/lib` 中**没有 Kafka Connector**，也没有 Iceberg Connector，仅有 `cep / files / csv / json / scala / table-*`。
- **没有任何 Flink 作业**（`jobs/` 下只有 `shell.md`），Kafka → Flink → 控制台链路尚未跑通。
- Kafka → Flink → Iceberg 写入链路未开始。
- Doris 未部署。
- 消息 Schema 尚未统一：Kafka 中同时存在简化测试消息和采集程序的包装消息（见第 5 节）。
- 后端仅是骨架：`/api/market/trend` 走 MyBatis-Plus 查询 PostgreSQL；`shell.md` 中的 DWD/DWS 表与 CSV 导出流程**未复验**。

### 3.3 已知问题

1. **明文凭据**：根目录 `application-dev.yml` 存放了 Alpaca Key/Secret，已被 `.gitignore` 排除，但仍建议改为环境变量并在 Alpaca 后台轮换。
2. **端口冲突**：Spring Boot `server.port=8081`，而宿主机 8081 已被 Flink JobManager 占用。
3. **文档不一致**：`jobs/shell.md` 让访问 `http://localhost:8080`，但 8080 已被 `spark-iceberg` 占用，且后端实际配置为 8081。
4. **后端数据源名不副实**：`application.properties` 使用 `jdbc:postgresql://localhost:5432/mysql_demo`（PostgreSQL 上的 `mysql_demo` 库），而 `mysql-demo` 容器处于停止状态。
5. **无版本控制**：项目根目录尚未初始化 git；`docker-compose.yml.bak` 是加入 Flink 之前的旧版，与当前配置不同步。

## 4. 目录结构

```
lakehouse-project/
├─ docker-compose.yml          # Kafka / Flink / Spark-Iceberg / Iceberg REST / MinIO
├─ spark-defaults.conf         # Spark + Iceberg catalog 配置
├─ application-dev.yml         # 本地凭据（敏感，不入库）
├─ ingestion/
│  └─ alpaca/
│     ├─ alpaca_to_kafka.py    # Alpaca → Kafka 采集脚本（支持 test / real）
│     └─ test_real_market.py   # 只打印行情、不写 Kafka 的调试脚本
├─ jobs/                       # Flink 作业目录（目前仅有 shell.md 启动说明）
├─ sql/                        # 分析 SQL（待补充）
├─ data/staging/               # 原始 CSV 与 Spark 导出结果（体积大，不入库）
├─ warehouse/                  # Iceberg 本地目录（当前为空，数据在 MinIO）
└─ backend/backend/            # Spring Boot 骨架（Maven，含静态 index.html）
```

## 5. 消息格式现状

Kafka 主题 `stock-quotes` 中采集程序写入的消息为包装结构，`data` 保留 Alpaca 原始事件：

```json
{
  "source": "alpaca",
  "mode": "test",
  "event_type": "t",
  "symbol": "FAKEPACA",
  "event_time": "2026-10-25T15:06:27.685351124Z",
  "ingest_time": "2026-10-25T15:06:29.523543+00:00",
  "data": { "T": "t", "S": "FAKEPACA", "p": 134.56, "s": 3 }
}
```

- `event_type` / `data.T`：`t` 成交、`q` 报价、`b` 分钟 K 线。
- 主题中还存在早期的简化测试消息 `{"symbol","price","volume","timestamp"}`，下游作业不能假设字段完全一致。

## 6. 服务与端口

| 服务 | 宿主机地址 | 容器内地址 |
| --- | --- | --- |
| Kafka | `localhost:9092` | `kafka:29092` |
| Flink Web UI | http://localhost:8081 | `jobmanager:8081` |
| Spark UI | http://localhost:8080 | `spark-iceberg:8080` |
| Spark 相关 | 8888 / 10000 / 10001 | 同左 |
| Iceberg REST | http://localhost:8181 | `rest:8181` |
| MinIO API / Console | http://localhost:9000 / http://localhost:9001 | `minio:9000` |
| PostgreSQL | `localhost:5432` | `postgres-demo:5432` |

Docker 网络名：`lakehouse-project_lakehouse`。**容器间通信必须用服务名**（如 `kafka:29092`），不能用 `localhost`。

## 7. 常用命令

```powershell
# 启动基础设施（Spark / Iceberg / MinIO / Kafka / Flink / PostgreSQL）
cd E:\lakehouse-project
docker compose up -d
docker ps

# Kafka
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic stock-quotes
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic stock-quotes --from-beginning --max-messages 3

# Flink
docker exec flink-jobmanager curl -s http://jobmanager:8081/overview
docker exec flink-jobmanager /opt/flink/bin/sql-client.sh
docker logs -f --tail 100 flink-taskmanager

# 采集脚本（先在当前终端设置环境变量）
$env:APCA_API_KEY_ID="<your key>"
$env:APCA_API_SECRET_KEY="<your secret>"
C:\Users\29390\anaconda3\python.exe E:\lakehouse-project\ingestion\alpaca\alpaca_to_kafka.py

# 本地启动后端（注意 8081 端口冲突）
cd E:\lakehouse-project\backend\backend
mvn spring-boot:run
```

## 8. 环境变量与安全

- 采集脚本从 `APCA_API_KEY_ID` / `APCA_API_SECRET_KEY` 读取凭据，缺任一变量会直接抛错。
- 凭据只放本地环境变量或 `.env`（已被 `.gitignore` 忽略），**不要写进代码或提交到仓库**。
- MinIO / PostgreSQL 当前使用演示级默认口令，仅限本机开发环境。

## 9. 阶段路线图

| 阶段 | 目标 | 状态 |
| --- | --- | --- |
| 一 | Alpaca → Python → Kafka → Flink → 控制台 | Kafka 段可用；Flink 缺 Connector、无作业，进行中 |
| 二 | Kafka → Flink → Iceberg/MinIO → Spark SQL 查询 | 未开始 |
| 三 | 离线处理与历史数据，按查询需求接入 Doris | 未开始 |
| 四 | Spring Boot API → Vue/ECharts 展示 | 仅有骨架，未开始 |

## 10. 操作约定

- 不要执行 `docker compose down -v`，不要随意删除容器卷或重建环境。
- 不覆盖已有采集脚本、配置、历史数据；改动前先备份并说明影响范围。
- 镜像内不保证包含所需 Connector / 驱动，使用前先用 `ls` 确认。
- 不要假设容器之间可用 `localhost` 通信。
