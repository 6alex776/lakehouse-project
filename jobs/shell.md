因为你的项目涉及多个技术栈（Docker 数据湖、Spark 计算、Python 数据流转、Java 后端），重启项目需要按**从底层到应用层**的顺序来。以下是每次重新开机或重启环境后，你需要执行的完整命令清单。

---

### 🐳 第一步：启动所有 Docker 基础设施
打开一个 **Windows CMD** 窗口（不要在 Anaconda 里），执行以下命令启动数据湖底座和 MySQL 数据库：

```cmd
# 1. 进入项目目录
cd /d E:\lakehouse-project

# 2. 启动 Spark、Iceberg、MinIO
docker compose up -d

# 3. 启动 MySQL 容器
docker start mysql-demo
```
*(执行完后，可以用 `docker ps` 检查一下是不是有 4 个容器状态全是 `Up`)*

---

### 🚀 第二步：启动 Spark 导出最新数据
我们需要把 ADS/DWS 层的最新数据导出成 CSV。

打开第二个 **Windows CMD** 窗口，执行：

```cmd
# 1. 进入 Spark SQL 交互终端
docker exec -it spark-iceberg spark-sql
```

进入 `spark-sql ()>` 后，粘贴以下 SQL 导出数据（覆盖之前的旧文件）：

```sql
INSERT OVERWRITE DIRECTORY '/home/iceberg/staging/ads_market_csv'
USING csv
OPTIONS ('header'='true')
SELECT * FROM demo.dws.dws_market_daily_summary;

exit;
```

---

### 🐍 第三步：将数据同步至 MySQL
我们需要用 Python 把刚才导出的 CSV 灌进 MySQL。

打开 **Anaconda Prompt**（就是带 `(base)` 前缀的那个窗口），执行：

```cmd
# 1. 进入项目目录
E:
cd \lakehouse-project

# 2. 运行导入脚本
python load_to_mysql.py
```
*(看到 `🎉 数据导入 MySQL 成功！` 即可进入下一步)*

---

### ☕ 第四步：启动 Java 后端
1. 打开 **IntelliJ IDEA**。
2. 打开你的 `backend` 项目（`E:\lakehouse-project\backend`）。
3. 找到 `FinanceDashboardApplication.java`，点击绿色的三角形 **Run**。
4. 在浏览器访问接口测试：`http://localhost:8080/api/market/trend`，看到 JSON 数据返回。

---

### 🎨 第五步：启动前端图表
1. 确保后端保持运行状态。
2. 在浏览器地址栏输入：`http://localhost:8080/index.html`（前提是你已经把 `index.html` 放到了 `src/main/resources/static` 下并重启过后端）。

---

### 📝 附：如果需要重新跑一遍 DWD/DWS 全量计算
如果你之前关掉 Spark 后数据还在（Iceberg 持久化在 MinIO 里），你就**不需要**重新跑。如果确实想重算，就在第二步的 `spark-sql` 里执行：

```sql
-- 重算 DWD
TRUNCATE TABLE demo.dwd.dwd_stock_daily_indicator;
INSERT INTO demo.dwd.dwd_stock_daily_indicator
SELECT trade_date, ticker, close_price,
  ROUND((close_price / LAG(close_price, 1) OVER(PARTITION BY ticker ORDER BY trade_date) - 1) * 100, 2) as daily_return,
  ROUND(AVG(close_price) OVER(PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN 4 PRECEDING AND CURRENT ROW), 2) as ma5,
  ROUND(AVG(close_price) OVER(PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN 19 PRECEDING AND CURRENT ROW), 2) as ma20
FROM demo.ods.ods_stock_daily;

-- 重算 DWS
TRUNCATE TABLE demo.dws.dws_market_daily_summary;
INSERT INTO demo.dws.dws_market_daily_summary
SELECT trade_date, COUNT(ticker) as total_stocks,
  SUM(CASE WHEN daily_return > 0 THEN 1 ELSE 0 END) as up_stocks,
  SUM(CASE WHEN daily_return < 0 THEN 1 ELSE 0 END) as down_stocks,
  SUM(CASE WHEN daily_return = 0 THEN 1 ELSE 0 END) as flat_stocks,
  ROUND(AVG(daily_return), 2) as avg_daily_return
FROM demo.dwd.dwd_stock_daily_indicator
GROUP BY trade_date;
```

**日常开发建议**：这一套流程其实就是你在企业里每天要跑的**“定时调度任务（Airflow/Crontab）”**。你在论文里把这几步写进“系统运行流程”章节，逻辑会非常严密。去执行吧，如果有哪一步报错，直接截图发我！