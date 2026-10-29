# Lakehouse Project — 股票实时行情数据湖仓

基于 Alpaca 实时行情的本科毕业设计项目：实时采集 → 消息队列 → 流式处理 → 数据湖 → 离线分析 → 查询服务 → 可视化。

> 本文档只记录**已实际验证**的状态；未验证部分单独列出，避免把“计划”当成“已完成”。

## 1. 目标链路（方案 B：精简主干 + AI 扩展）

```
Alpaca ─→ Kafka ─→ Flink ─→ Iceberg(MinIO)
                     │            │
                     └→ ADS 指标(PostgreSQL)  └→ Spark 按需批处理
                                │
                     Spring Boot API ─→ Vue + ECharts
                                │
                     ai-service (FastAPI + Ollama)
```

### 1.1 选型结论

| 决策 | 结论 | 原因 |
| --- | --- | --- |
| 分析引擎 | Spark **按需执行**，不常驻 | 已有容器与配置；承担历史回填、每日重算、指标回测 |
| 服务层 | PostgreSQL 存 ADS 指标 | 数据量为每天千行级，查询毫秒级，运维成本最低 |
| Doris | **延后**，只写进“扩展设计” | FE+BE 需常驻且内存占用高，当前量级体现不出并发优势 |
| 实时计算 | Flink 负责清洗、窗口聚合、写湖 | 是项目的核心亮点，工作量应集中在这里 |
| AI | 独立 `ai-service`，不进流式链路 | 指标由代码计算，LLM 只做解释，保证结果可复现 |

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
| 数据库 | PostgreSQL 15（运行中，库 `lakehouse_demo`，ADS 服务层）；MySQL 8.0（容器已停止） |
| 待接入 | Vue + ECharts、本地 AI 服务（FastAPI + Ollama） |
| 已延后 | Apache Doris（仅作为论文的扩展设计，暂不部署） |
| 本机工具 | Maven 3.9.10、JDK 24（仅用于本地构建，Flink 运行时为 Java 17） |

## 3. 当前状态

### 3.1 已验证

- Alpaca WebSocket 连接与认证成功。
- 测试模式订阅 `FAKEPACA` 可产生消息；真实模式已成功订阅 12 只标的（5 只 ETF + 7 只个股）并写入真实成交数据。
- Kafka 主题 `stock-quotes` 存在，3 个分区；早期 16 条为测试数据，阶段 1 起已写入真实成交消息。
- 消息以 `symbol` 为 key，实测同一标的分区固定（META/AAPL/MSFT → 0，NVDA/SPY → 2）。
- Flink 集群正常：REST 返回 1 个 TaskManager、2 个 slots、当前 0 个作业。
- Flink 容器内可解析 `kafka` 主机并连通 `kafka:29092`（TCP 通）。
- MinIO、Iceberg REST、Spark-Iceberg、PostgreSQL 容器均在运行。
- Flink 已挂载 Kafka Connector `3.4.0-1.20`（JM 与 TM 均已确认），冒烟作业 `kafka-to-console-smoke` 提交后处于 RUNNING。
- 已实现 1 分钟 OHLC 窗口聚合（事件时间 + 5 秒水位线 + checkpoint）。bounded 回放结果与独立 Python 重算完全一致（AAPL 15:06 窗口：count 12 / volume 792 / O 347.415 / H 347.45 / L 347.38 / C 347.405）；连续模式在 10-28 15:01–15:02（UTC）产出 8 只标的窗口。
- 故障恢复已验证：重启 TaskManager 后作业从 `chk-4` 恢复（`restored=1`、`failed=0`），同一 job id 保持 RUNNING；恢复后 15:13–15:14（UTC）窗口继续产出。
- Iceberg 环境就绪：Flink 挂载 `iceberg-flink-runtime-1.20-1.10.0`、`iceberg-aws-bundle-1.10.0` 与 Hadoop client 3.3.6；REST catalog 元数据持久化到命名卷 `rest_catalog`；已建 `lake.ods/dwd/dws/ads` 四个命名空间。
- 跨引擎验证通过：Flink 写入 Iceberg 后，Spark 通过 `lake`（REST catalog）可读；旧 `demo`（hadoop catalog）表仍可读。
- Kafka → Flink → Iceberg 落湖已打通：作业 `kafka-dwd-bars-1m-iceberg` 连续写入 `lake.dwd.stock_bars_1m`，行数随行情增长（341 → 363），Spark 可查最新窗口。
- checkpoint 已落 MinIO：`s3://warehouse/flink-checkpoints/<jobid>/chk-N`；重启 TaskManager 后从 `chk-3` 恢复（`restored=1`、`failed=0`），作业保持 RUNNING 并继续写入。
- DWS/ADS 批处理已完成：`lake.dws.stock_daily` 共 34 行（3 个交易日 × 标的）；ADS 汇总写入 PostgreSQL `ads_market_daily_summary`（10-29：12 只、4 涨 8 跌、平均 -1.16%）。原 80 行历史数据保留在 `ads_market_daily_summary_legacy`。
- 指标计算已完成：历史日线（2010-01-04 至 2026-10-22，7 只个股共 28,868 行）已入湖 `lake.ods.stock_daily_hist`，与实时日线合并后写入 PG `ads_stock_daily_indicators`（28,902 行 / 12 标的）。AAPL 2026-10-29：MA5 346.917、MA20 340.248、RSI14 67.94、MACD 4.4725、20 日波动率 13.06%、最大回撤 -3.15%、Sharpe 5.81。
- 后端 API 已实现并验证：`/api/market/list`、`/summary`、`/trend?symbols=`、`/indicators/{symbol}`；超过 4 个标的返回 400。代码按 **controller / service / entity / mapper** 四层组织：Controller 只做参数校验，Service 负责数据组装，Mapper 用 MyBatis-Plus 注解 SQL（`DISTINCT ON`、窗口函数），JSON 字段统一 snake_case。服务运行在 8082，需用 JDK 17。
- 前端已完成：`frontend/`（Vue 3 + Vite + ECharts），12 标的自选列表、最多 4 条价格曲线对比、9 项指标卡、市场涨跌堆叠图；`/api` 代理到 8082。浏览器实测无控制台报错，生产构建通过。
- PostgreSQL 已并入 compose，数据存放在命名卷 `lakehouse-project_pg_data`；容器重建后验证数据仍完整。

### 3.2 未验证 / 待完成

- **ETF 缺历史日线**：`stock_long.csv` 只覆盖 S&P 个股，SPY/QQQ/DIA/IWM/ONEQ 仅有 3 天实时数据，MA5/RSI 等长周期指标为空；需要接 Alpaca 历史行情回填。
- **断线重连待实测**：采集脚本已加入指数退避重连（5s → 60s），尚未在真实断线场景下验证。
- **ODS 原始事件写入未接**：`lake.ods.stock_events` 结构已就绪，写入作业尚未接；DWS/ADS 批处理目前需手动触发，定时调度未做。
- Doris 未部署（按方案 B 延后，不阻塞主线）。
- 消息 Schema 尚未统一：Kafka 中同时存在简化测试消息和采集程序的包装消息（见第 5 节）。
- **旧静态页仍在后端**：`backend/.../static/index.html` 仍指向 8081 的旧接口，已被 `frontend/` 取代；把构建产物并入 Spring Boot static 的单端口部署未做。

### 3.3 已知问题

1. **明文凭据**：根目录 `application-dev.yml` 存放了 Alpaca Key/Secret，已被 `.gitignore` 排除，但仍建议改为环境变量并在 Alpaca 后台轮换。
2. **端口冲突（已解决）**：后端已从 8081 改为 8082，8081 留给 Flink JobManager。
3. **文档不一致**：`jobs/shell.md` 让访问 `http://localhost:8080`，但 8080 已被 `spark-iceberg` 占用，且后端实际配置为 8082。
4. **后端数据源（已修正）**：已切换到 PostgreSQL 的 `lakehouse_demo` 库，表结构与 80 行数据已迁移；旧库 `mysql_demo` 已删除，备份见 `data/backup/mysql_demo_20261027.sql`。
5. **无版本控制**：项目根目录尚未初始化 git；`docker-compose.yml.bak` 是加入 Flink 之前的旧版，与当前配置不同步。
6. **PostgreSQL 已并入 compose（已解决）**：`postgres` 服务使用外部命名卷 `lakehouse-project_pg_data`，数据已从匿名卷迁移并验证。新机器首次部署需先执行 `docker volume create lakehouse-project_pg_data`。
7. **Spark 镜像 Hadoop 版本混搭**：`hadoop-client-api 3.4.1` 与 `hadoop-aws 3.3.6` 并存，s3a 的时间参数若走 3.4 默认值（`60s`/`24h`）会被 3.3 的 `getLong` 解析失败；已在 `spark-defaults.conf` 显式补齐数值配置。

## 4. 目录结构

```
lakehouse-project/
├─ docker-compose.yml          # Kafka / Flink / Spark-Iceberg / Iceberg REST / MinIO
├─ spark-defaults.conf         # Spark + Iceberg catalog 配置
├─ application-dev.yml         # 本地凭据（敏感，不入库；阶段 0 计划移除）
├─ ingestion/
│  └─ alpaca/
│     ├─ alpaca_to_kafka.py    # Alpaca → Kafka 采集脚本（支持 test / real）
│     └─ test_real_market.py   # 只打印行情、不写 Kafka 的调试脚本
├─ load_ads_to_postgres.py     # ADS CSV -> PostgreSQL（psycopg2）
├─ compute_indicators.py       # 日线 CSV -> 技术指标 -> PostgreSQL
├─ flink/lib/                  # Kafka / Iceberg / AWS / Hadoop 依赖 JAR（不入库）
├─ flink/checkpoints/          # Flink checkpoint 运行时数据（不入库）
├─ jobs/                       # Flink SQL 作业与 catalog 初始化脚本
├─ sql/                        # 分析 SQL、Iceberg 表 DDL（待补充）
├─ data/staging/               # 原始 CSV 与 Spark 导出结果（体积大，不入库）
├─ data/backup/                # 数据库 pg_dump 备份（不入库）
├─ warehouse/                  # Iceberg 本地目录（当前为空，数据在 MinIO）
├─ backend/backend/            # Spring Boot + MyBatis-Plus API
├─ frontend/                   # Vue 3 + ECharts 看板（Vite，端口 5173）
└─ ai-service/                 # 计划：FastAPI + Ollama 本地分析服务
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

### 5.1 标的数据范围（目标，尚未实施）

- **指数用 ETF 代理**（Alpaca 的 IEX 流不能直接订阅指数）：

  | 展示对象 | 标的 |
  | --- | --- |
  | 标普 500 | `SPY` |
  | 纳斯达克 100 | `QQQ` |
  | 纳斯达克综合 | `ONEQ` |
  | 道琼斯 | `DIA` |
  | 罗素 2000 | `IWM` |

- 自选池规划 12–15 只，由采集脚本的 `REAL_SYMBOLS` 配置，加标的只改配置，不改表结构。
- **只订阅 `trades` + `bars`，不订阅 `quotes`**：quotes 事件量过大，十几只标的会压满单机 Kafka/Flink。
- Kafka 发送以 `symbol` 作为消息 key，保证同一标的有序、便于按标的回放。
- 页面采用自选列表（watchlist）：列表可切换标的，图表最多同时对比 4 条曲线。
- 基金数据不在 Alpaca 覆盖范围（只有美股与 ETF），如需国内基金净值，另接 akshare 批量导入。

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
| 后端 API | `localhost:8082` | — |

Docker 网络名：`lakehouse-project_lakehouse`。**容器间通信必须用服务名**（如 `kafka:29092`），不能用 `localhost`。

## 7. 常用命令

```powershell
# 启动基础设施（Spark / Iceberg / MinIO / Kafka / Flink / PostgreSQL）
cd E:\lakehouse-project
# 首次在新机器部署时先创建外部数据卷，否则 compose 会报错
docker volume create lakehouse-project_pg_data
docker compose up -d
docker ps

# Kafka
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic stock-quotes
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic stock-quotes --from-beginning --max-messages 3

# Flink
# 阶段 2：先下载 Kafka Connector（顺序不能反，文件不存在时 compose 会把挂载点建成空目录）
New-Item -ItemType Directory -Force E:\lakehouse-project\flink\lib | Out-Null
Invoke-WebRequest -Uri "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar" -OutFile "E:\lakehouse-project\flink\lib\flink-sql-connector-kafka-3.4.0-1.20.jar"
docker exec flink-jobmanager curl -s http://jobmanager:8081/overview
docker exec flink-jobmanager /opt/flink/bin/sql-client.sh
docker logs -f --tail 100 flink-taskmanager

# Spark：demo=旧 hadoop catalog，lake=新 REST catalog（Flink 写入的表）
docker exec spark-iceberg spark-sql -e "SHOW TABLES IN demo.ods; SHOW TABLES IN lake.ods;"

# 提交落湖作业（Kafka 成交 -> 1 分钟 OHLC -> Iceberg DWD）
docker cp E:\lakehouse-project\jobs\dwd_bars_1m.sql flink-jobmanager:/tmp/dwd_bars_1m.sql
docker exec flink-jobmanager /opt/flink/bin/sql-client.sh -f /tmp/dwd_bars_1m.sql

# Spark 批处理：生成 DWS 日线并导出 ADS CSV 到 data/staging
docker cp E:\lakehouse-project\jobs\spark_dws_ads.sql spark-iceberg:/tmp/spark_dws_ads.sql
docker exec spark-iceberg spark-sql -f /tmp/spark_dws_ads.sql

# ADS CSV -> PostgreSQL
C:\Users\29390\anaconda3\python.exe E:\lakehouse-project\load_ads_to_postgres.py

# 历史日线入湖并导出指标输入（批处理）
docker cp E:\lakehouse-project\jobs\spark_indicators_input.sql spark-iceberg:/tmp/spark_indicators_input.sql
docker exec spark-iceberg spark-sql -f /tmp/spark_indicators_input.sql

# 计算技术指标并写入 PostgreSQL
C:\Users\29390\anaconda3\python.exe E:\lakehouse-project\compute_indicators.py

# 采集脚本（先在当前终端设置环境变量）
$env:APCA_API_KEY_ID="<your key>"
$env:APCA_API_SECRET_KEY="<your secret>"
C:\Users\29390\anaconda3\python.exe E:\lakehouse-project\ingestion\alpaca\alpaca_to_kafka.py

# 本地启动后端（8082，8081 留给 Flink；必须用 JDK 17）
$env:JAVA_HOME='C:\Users\29390\.jdks\ms-17.0.15'
cd E:\lakehouse-project\backend\backend
mvn spring-boot:run

# 前端（开发模式，需后端 8082 已启动）
cd E:\lakehouse-project\frontend
npm install
npm run dev
```

## 8. 环境变量与安全

- 采集脚本从 `APCA_API_KEY_ID` / `APCA_API_SECRET_KEY` 读取凭据，缺任一变量会直接抛错。
- 凭据只放本地环境变量或 `.env`（已被 `.gitignore` 忽略），**不要写进代码或提交到仓库**。
- MinIO / PostgreSQL 当前使用演示级默认口令，仅限本机开发环境。

## 9. 阶段路线图（方案 B）

| 阶段 | 内容 | 主要产出 | 状态 / 成功标志 |
| --- | --- | --- | --- |
| 0 | 工程与安全基线 | 初始化 git；凭据改环境变量；后端端口改 8082 | ✅ 已通过（git 初始化与凭据清理由你完成） |
| 1 | 采集侧改造 | `REAL_SYMBOLS` 扩到 12 只（含 SPY/QQQ/ONEQ/DIA/IWM）；去掉 quotes；按 symbol 发 key | ✅ 已通过：真实行情入 Kafka，同标的分区固定 |
| 2 | Flink 打通消费 | 挂载 `flink-sql-connector-kafka-3.4.0-1.20.jar`；`jobs/kafka_console_test.sql`（raw → print） | ✅ 已提交并 RUNNING（print 输出待日志确认） |
| 3 | 实时计算 | 解析清洗、事件时间 + 水位线、1 分钟 OHLC、checkpoint | ✅ 全部通过：聚合正确、连续输出、chk-4 故障恢复、恢复后继续产出 |
| 4 | 落湖与按需批处理 | Flink → Iceberg（ODS/DWD/DWS）；Spark 按需回填、重算、回测 | ✅ 已完成 DWD/DWS/ADS + S3 checkpoint + Spark 读取；ODS 写入与定时调度待做 |
| 5 | 指标计算与 ADS | 涨跌幅、MA5/20、RSI、MACD、波动率、最大回撤、Sharpe 落 PostgreSQL | ✅ 已完成（历史入湖 + 指标落 PG）；ETF 历史回填待做 |
| 6 | 后端 API | 自选列表、趋势（最多 4 个 symbol）、指标、AI 分析接口 | ✅ 四接口已实现并验证；AI 接口待阶段 8 |
| 7 | 前端 | Vue + ECharts：watchlist 切换、4 条曲线对比、指标卡片 | ✅ 已完成并浏览器验证；生产构建通过 |
| 8 | 本地 AI | FastAPI + Ollama，只读 ADS 指标，输出中文解读 | 同输入结果可复现；数字与 ADS 表完全一致 |
| 9 | 可选扩展 | Doris 接 ADS、akshare 基金数据、SSE 推送、Airflow 调度 | 按论文需要选 1–2 项 |

**最小可交付版本**（时间紧时保底）：阶段 1 → 2 → 3（仅用 `bars`）→ 4 → 5 → 6 → 7 → 8 的最小版；阶段 9 全部作为“扩展设计”写入论文。

**当前进度**：阶段 0–7 已完成；阶段 8 本地 AI 未开始。

## 10. 操作约定

- 不要执行 `docker compose down -v`，不要随意删除容器卷或重建环境。
- 不覆盖已有采集脚本、配置、历史数据；改动前先备份并说明影响范围。
- 镜像内不保证包含所需 Connector / 驱动，使用前先用 `ls` 确认。
- 不要假设容器之间可用 `localhost` 通信。
- 指标计算必须由确定性代码完成并落表，AI 只负责解释；AI 输出固定附带“不构成投资建议”声明。
- 实时链路验证需同时满足两个条件：**美股常规交易时段（9:30–16:00 ET，约北京 21:30–次日 04:00）** 且 **采集脚本正在运行**。缺任一条件都不会有新消息，不要据此判断链路故障。
