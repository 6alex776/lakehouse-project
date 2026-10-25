import pandas as pd
from sqlalchemy import create_engine, text
import glob

files = glob.glob(r"E:\lakehouse-project\data\staging\ads_market_csv\*.csv")
if not files:
    print("找不到 CSV 文件，请确认 Spark 导出成功！")
    exit()

df = pd.read_csv(files[0])
print(f"读取到 {len(df)} 行数据。正在连接 MySQL...")

# ⚠️ 注意：这里先不写库名，直接连 MySQL 服务
engine = create_engine('mysql+pymysql://root:123456@localhost:3307/')

# 使用 with 语句自动管理连接，并创建数据库
with engine.connect() as conn:
    conn.execute(text("CREATE DATABASE IF NOT EXISTS mysql_demo"))
    print("数据库 mysql_demo 检查/创建成功！")

# 然后重新连接到这个新建的库
engine = create_engine('mysql+pymysql://root:123456@localhost:3307/mysql_demo')

# 写入数据
df.to_sql('ads_market_daily_summary', engine, if_exists='replace', index=False)
print("🎉 数据导入 MySQL 成功！")