package com.linus.backend.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.linus.backend.entity.MarketDailySummary;
import org.apache.ibatis.annotations.Mapper;

@Mapper
public interface MarketDailySummaryMapper extends BaseMapper<MarketDailySummary> {
    // 继承 BaseMapper 后，自动拥有了 selectList、insert 等基础 CRUD 方法
}