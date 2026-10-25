package com.linus.backend.entity;

import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

@Data // 使用 Lombok 自动生成 getter/setter
@TableName("ads_market_daily_summary") // 映射到 MySQL 表名
public class MarketDailySummary {
    @TableId
    private String tradeDate;
    private Integer totalStocks;
    private Integer upStocks;
    private Integer downStocks;
    private Integer flatStocks;
    private Double avgDailyReturn;
}