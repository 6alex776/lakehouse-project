package com.linus.backend.controller;

import com.linus.backend.entity.MarketDailySummary;
import com.linus.backend.entity.StockDailyIndicator;
import com.linus.backend.service.MarketService;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 行情查询接口层：只做参数校验与协议输出，业务逻辑在 MarketService。
 */
@RestController
@RequestMapping("/api/market")
@CrossOrigin // 允许前端跨域
public class MarketController {

    /** 图表最多同时对比 4 个标的 */
    private static final int MAX_SYMBOLS = 4;
    /** 单次查询的最大行数 */
    private static final int MAX_LIMIT = 250;

    private final MarketService marketService;

    public MarketController(MarketService marketService) {
        this.marketService = marketService;
    }

    @GetMapping("/list")
    public List<StockDailyIndicator> list() {
        return marketService.listIndicators();
    }

    @GetMapping("/summary")
    public List<MarketDailySummary> summary(
            @RequestParam(value = "limit", defaultValue = "30") int limit) {
        return marketService.recentSummary(clamp(limit));
    }

    @GetMapping("/trend")
    public Map<String, Object> trend(
            @RequestParam("symbols") String symbols,
            @RequestParam(value = "days", defaultValue = "30") int days) {
        return marketService.trend(parseSymbols(symbols), clamp(days));
    }

    @GetMapping("/indicators/{symbol}")
    public List<StockDailyIndicator> indicators(
            @PathVariable("symbol") String symbol,
            @RequestParam(value = "limit", defaultValue = "30") int limit) {
        return marketService.indicators(normalizeSymbol(symbol), clamp(limit));
    }

    private List<String> parseSymbols(String symbols) {
        if (symbols == null || symbols.trim().isEmpty()) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST, "symbols 不能为空");
        }
        LinkedHashSet<String> unique = new LinkedHashSet<String>();
        for (String part : symbols.split(",")) {
            String symbol = part.trim().toUpperCase(Locale.ROOT);
            if (symbol.isEmpty()) {
                continue;
            }
            if (!isValidSymbol(symbol)) {
                throw new ResponseStatusException(
                        HttpStatus.BAD_REQUEST, "非法标的: " + symbol);
            }
            unique.add(symbol);
        }
        if (unique.isEmpty()) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST, "symbols 不能为空");
        }
        if (unique.size() > MAX_SYMBOLS) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "一次最多查询 " + MAX_SYMBOLS + " 个标的");
        }
        return new ArrayList<String>(unique);
    }

    private String normalizeSymbol(String symbol) {
        String normalized = symbol == null
                ? ""
                : symbol.trim().toUpperCase(Locale.ROOT);
        if (!isValidSymbol(normalized)) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST, "非法标的: " + symbol);
        }
        return normalized;
    }

    private boolean isValidSymbol(String symbol) {
        return symbol.matches("[A-Z0-9.\\-]{1,10}");
    }

    private int clamp(int value) {
        if (value < 1) {
            return 1;
        }
        return Math.min(value, MAX_LIMIT);
    }
}
