import pandas as pd
from sqlalchemy import create_engine
import glob

files = glob.glob(r"E:\lakehouse-project\data\staging\ads_market_csv\*.csv")
if not files:
    print("找不到 CSV 文件，请确认 Spark 导出成功！")
    exit()

df = pd.read_csv(files[0])
print(f"读取到 {len(df)} 行数据。正在连接 MySQL...")

engine = create_engine('postgresql://postgres:123456@localhost:5432/mysql_demo')

df.to_sql('ads_market_daily_summary', engine, if_exists='replace', index=False)
print("🎉 数据导入 MySQL 成功！")