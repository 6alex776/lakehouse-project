package com.linus.backend.controller;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.linus.backend.entity.MarketDailySummary;
import com.linus.backend.mapper.MarketDailySummaryMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/market")
@CrossOrigin // 允许前端跨域
public class MarketController {

    @Autowired
    private MarketDailySummaryMapper summaryMapper;

    @GetMapping("/trend")
    public List<MarketDailySummary> getMarketTrend() {
        // 使用 MyBatis-Plus 的 QueryWrapper 构建查询
        QueryWrapper<MarketDailySummary> queryWrapper = new QueryWrapper<>();
        queryWrapper.orderByDesc("trade_date") // 按日期倒序
                .last("LIMIT 10");        // 拿最近 10 天

        // selectList 是 BaseMapper 自带的，底层自动执行 SQL
        return summaryMapper.selectList(queryWrapper);
    }
}