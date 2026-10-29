package com.linus.backend.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.linus.backend.entity.MarketDailySummary;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

@Mapper
public interface MarketDailySummaryMapper extends BaseMapper<MarketDailySummary> {

    /**
     * 最近的 N 个交易日市场汇总，按日期倒序。
     */
    @Select("SELECT trade_date, total_stocks, up_stocks, down_stocks, flat_stocks, "
            + "avg_daily_return "
            + "FROM ads_market_daily_summary "
            + "ORDER BY trade_date DESC LIMIT #{limit}")
    List<MarketDailySummary> selectRecent(@Param("limit") int limit);
}
