#pragma once
#include <string>

struct MarketTickEvent {
    std::string ticker;
    double today_unit_price;
    double total_price;
    long long sum_qty;
    double cagr;
    double intraday_high;
    double intraday_low;
    long long volume;
};

struct StockPortfolioFrame {
    char ticker[64];         
    char company_name[128];  
    long long sum_qty;
    char avg_date[64];       
    double total_price;
    double years_held;
    double down_from_ath;
    double cagr;
    double avg_unit_price;
    double today_unit_price;
    double ath;
    double high_52w;
    double pe;
    double sector_pe;
    double ind_pe;
    double eps;
    double iv_rs;
    double roce_pct;
    double roa_12m_pct;
    double roe_pct;
    double intraday_high;  
    double intraday_low;   
    double all_time_low;
    double low_52w;
    double prev_closing;
    long long volume;       
    
    std::string cached_rendered_string;
};
