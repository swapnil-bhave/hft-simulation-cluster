CREATE DATABASE IF NOT EXISTS hft_historian_db;
USE hft_historian_db;

CREATE TABLE IF NOT EXISTS portfolio_static (
    ticker VARCHAR(10) PRIMARY KEY,
    company_name VARCHAR(100),
    ath DECIMAL(15,2),
    all_time_low DECIMAL(15,2),
    sector_pe DECIMAL(10,2),
    ind_pe DECIMAL(10,2),
    avg_date VARCHAR(20),
    avg_unit_price DECIMAL(15,4),
    years_held DECIMAL(10,2),
    high_52w DECIMAL(15,4),
    low_52w DECIMAL(15,4),
    pe DECIMAL(10,2),
    eps DECIMAL(10,2),
    iv_rs DECIMAL(15,2),
    roce_pct DECIMAL(10,2),
    roa_12m_pct DECIMAL(10,2),
    roe_pct DECIMAL(10,2),
    prev_closing DECIMAL(15,4)
);

CREATE TABLE IF NOT EXISTS market_ticks_ledger (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    ticker VARCHAR(10),
    today_unit_price DECIMAL(20,4),
    total_price DECIMAL(20,4),
    sum_qty BIGINT,
    cagr DECIMAL(10,2),
    intraday_high DECIMAL(20,4),
    intraday_low DECIMAL(20,4),
    volume BIGINT,
    event_timestamp BIGINT,
    ticker_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (ticker) REFERENCES portfolio_static(ticker),
    INDEX idx_ticker_time (ticker, ticker_timestamp)
);
