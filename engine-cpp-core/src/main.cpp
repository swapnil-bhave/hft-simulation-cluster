#include <iostream>
#include <fstream>
#include <vector>
#include <string>
#include <cstring>
#include <atomic>
#include <unistd.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <cerrno>
#include <thread>
#include <librdkafka/rdkafkacpp.h>
#include "json.hpp"
#include "market_structures.hpp"

using json = nlohmann::json;

const int PORT = 9999;
const int START_ROW = 4;  // row 1: title, row 2: col header, row 3: separator, row 4+: data

struct StockPrevious {
    double total_price;
    double cagr;
    double today_unit_price;
    double dath;
    double intraday_high;
    double intraday_low;
    long long volume;
};

std::vector<StockPortfolioFrame> g_portfolio;
std::vector<StockPrevious> g_prev_values;
int g_client_socket = -1;
std::atomic<bool> g_running{true};

void send_to_terminal(const std::string& str) {
    if (g_client_socket >= 0) {
        ssize_t sent = send(g_client_socket, str.c_str(), str.length(), MSG_NOSIGNAL);
        if (sent < 0) {
            g_client_socket = -1;
        }
    }
}

double safe_get_flexible(const json& j, const std::string& snake_key, const std::string& camel_key) {
    if (j.contains(snake_key) && !j[snake_key].is_null() && j[snake_key].is_number())
        return j[snake_key].get<double>();
    if (j.contains(camel_key) && !j[camel_key].is_null() && j[camel_key].is_number())
        return j[camel_key].get<double>();
    return 0.0;
}

long long safe_get_long_flexible(const json& j, const std::string& snake_key, const std::string& camel_key) {
    if (j.contains(snake_key) && !j[snake_key].is_null() && j[snake_key].is_number_integer())
        return j[snake_key].get<long long>();
    if (j.contains(camel_key) && !j[camel_key].is_null() && j[camel_key].is_number_integer())
        return j[camel_key].get<long long>();
    return 0LL;
}

std::string format_portfolio_row(const StockPortfolioFrame& s) {
    char buffer[512];
    double dath = (s.ath > 0.0) ? ((s.ath - s.today_unit_price) / s.ath * 100.0) : 0.0;
    snprintf(buffer, sizeof(buffer),
             "%-11.11s | %11.2f | %6.1f%% | %9.2f | %7.2f%% | %9.2f | %9.2f | %12lld",
             s.ticker, s.total_price, s.cagr, s.today_unit_price, dath,
             s.intraday_high, s.intraday_low, s.volume);
    return std::string(buffer);
}

std::string format_portfolio_row_with_colors(const StockPortfolioFrame& s, const StockPrevious& prev) {
    const std::string G = "\033[1;32m", R = "\033[1;31m", X = "\033[0m";

    double curr_dath = (s.ath > 0.0) ? ((s.ath - s.today_unit_price) / s.ath * 100.0) : 0.0;

    auto col = [&](double cur, double prv, const char* fmt) -> std::string {
        char buf[32]; snprintf(buf, sizeof(buf), fmt, cur);
        if (cur == prv) return std::string(buf);
        return (cur > prv ? G : R) + buf + X;
    };

    char ticker_buf[16], dath_buf[16], vol_buf[16];
    snprintf(ticker_buf, sizeof(ticker_buf), "%-11.11s", s.ticker);
    snprintf(dath_buf,   sizeof(dath_buf),   "%7.2f",    curr_dath);
    snprintf(vol_buf,    sizeof(vol_buf),    "%12lld",   s.volume);

    // dATH: GREEN when shrinking (recovering toward ATH), RED when growing (falling away)
    std::string dath_col = (curr_dath == prev.dath) ? std::string(dath_buf)
                         : (curr_dath < prev.dath ? G : R) + dath_buf + X;
    std::string vol_col  = (s.volume == prev.volume) ? std::string(vol_buf)
                         : (s.volume > prev.volume ? G : R) + vol_buf + X;

    return std::string(ticker_buf)
         + " | " + col(s.total_price,      prev.total_price,      "%11.2f")
         + " | " + col(s.cagr,             prev.cagr,             "%6.1f") + "%"
         + " | " + col(s.today_unit_price, prev.today_unit_price, "%9.2f")
         + " | " + dath_col + "%"
         + " | " + col(s.intraday_high,    prev.intraday_high,    "%9.2f")
         + " | " + col(s.intraday_low,     prev.intraday_low,     "%9.2f")
         + " | " + vol_col;
}

void process_and_diff_tick(const MarketTickEvent& tick) {
    for (size_t i = 0; i < g_portfolio.size(); ++i) {
        if (strcmp(g_portfolio[i].ticker, tick.ticker.c_str()) == 0) {
            g_portfolio[i].today_unit_price = tick.today_unit_price;
            g_portfolio[i].total_price = tick.total_price;
            g_portfolio[i].sum_qty = tick.sum_qty;
            g_portfolio[i].cagr = tick.cagr;
            g_portfolio[i].intraday_high = tick.intraday_high;
            g_portfolio[i].intraday_low = tick.intraday_low;
            g_portfolio[i].volume = tick.volume;

            // Format without colors to check if changed
            std::string new_clean_row = format_portfolio_row(g_portfolio[i]);
            std::string old_clean_row = g_portfolio[i].cached_rendered_string;

            // Only update if the data actually changed
            if (new_clean_row != old_clean_row) {
                std::string new_colored_row = format_portfolio_row_with_colors(g_portfolio[i], g_prev_values[i]);
                int screen_row = START_ROW + i;

                // Send cursor jump to start of row and the entire colored line
                // \033[K clears to end of line to prevent old digits from showing
                std::string cursor_home = "\033[" + std::to_string(screen_row) + ";1H";
                send_to_terminal(cursor_home + new_colored_row + "\033[K");

                g_portfolio[i].cached_rendered_string = new_clean_row;

                // Update previous values for next comparison
                g_prev_values[i].total_price = tick.total_price;
                g_prev_values[i].cagr = tick.cagr;
                g_prev_values[i].today_unit_price = tick.today_unit_price;
                g_prev_values[i].dath = (g_portfolio[i].ath > 0.0)
                    ? ((g_portfolio[i].ath - tick.today_unit_price) / g_portfolio[i].ath * 100.0)
                    : 0.0;
                g_prev_values[i].intraday_high = tick.intraday_high;
                g_prev_values[i].intraday_low = tick.intraday_low;
                g_prev_values[i].volume = tick.volume;
            }
        }
    }
}

void kafka_worker_loop() {
    std::this_thread::sleep_for(std::chrono::seconds(5));
    std::string errstr;
    RdKafka::Conf *conf = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL);
    conf->set("bootstrap.servers", "hft-kafka-broker:29092", errstr);
    conf->set("group.id", "cpp_render_engine_group", errstr);
    conf->set("auto.offset.reset", "latest", errstr);

    RdKafka::KafkaConsumer *consumer = RdKafka::KafkaConsumer::create(conf, errstr);
    delete conf;
    if (!consumer) return;

    std::vector<std::string> topics = {"market-ticks"};
    consumer->subscribe(topics);

    while (g_running) {
        RdKafka::Message *msg = consumer->consume(10);
        if (!msg) continue;

        if (msg->err() == RdKafka::ERR_NO_ERROR) {
            try {
                if (!msg->payload() || msg->len() == 0) {
                    delete msg;
                    continue;
                }
                auto payload = json::parse(std::string(static_cast<const char *>(msg->payload()), msg->len()));
                MarketTickEvent tick{
                    payload.value("ticker", "UNK"),
                    safe_get_flexible(payload, "today_unit_price", "TodayUnitPrice"),
                    safe_get_flexible(payload, "total_price", "TotalPrice"),
                    safe_get_long_flexible(payload, "sum_qty", "SumQty"),
                    safe_get_flexible(payload, "cagr", "Cagr"),
                    safe_get_flexible(payload, "intraday_high", "IntradayHigh"),
                    safe_get_flexible(payload, "intraday_low", "IntradayLow"),
                    safe_get_long_flexible(payload, "volume", "Volume")
                };
                process_and_diff_tick(tick);
            } catch (const std::exception& e) {
                std::cerr << "[WARN] Kafka message parse error: " << e.what() << std::endl;
            } catch (...) {
                std::cerr << "[WARN] Unknown error processing Kafka message" << std::endl;
            }
        }
        delete msg;
    }
    consumer->close();
    delete consumer;
}

int main() {
    std::ifstream file("/app/config/portfolio_bootstrap.json");
    if (!file.is_open()) return 1;
    json bootstrap_data;
    try {
        file >> bootstrap_data;
    } catch (const std::exception& e) {
        std::cerr << "[ERROR] Failed to parse portfolio JSON: " << e.what() << std::endl;
        return 1;
    } catch (...) {
        std::cerr << "[ERROR] Unknown error parsing portfolio JSON" << std::endl;
        return 1;
    }
    file.close();

    for (auto& item : bootstrap_data) {
        StockPortfolioFrame row{};
        try {
            std::string t_str = item.value("ticker", "UNK");
            std::string c_str = item.value("company_name", "Unknown");
            std::string d_str = item.value("avg_date", "01-Jan-26");

            memset(row.ticker, 0, sizeof(row.ticker));
            memset(row.company_name, 0, sizeof(row.company_name));
            memset(row.avg_date, 0, sizeof(row.avg_date));

            strncpy(row.ticker, t_str.c_str(), sizeof(row.ticker) - 1);
            strncpy(row.company_name, c_str.c_str(), sizeof(row.company_name) - 1);
            strncpy(row.avg_date, d_str.c_str(), sizeof(row.avg_date) - 1);
            
            row.sum_qty = safe_get_long_flexible(item, "sum_qty", "SumQty");
            row.total_price = safe_get_flexible(item, "total_price", "TotalPrice");
            row.years_held = safe_get_flexible(item, "years_held", "YearsHeld");
            row.down_from_ath = safe_get_flexible(item, "down_from_ath", "DownFromAth");
            row.cagr = safe_get_flexible(item, "cagr", "Cagr");
            row.avg_unit_price = safe_get_flexible(item, "avg_unit_price", "AvgUnitPrice");
            row.today_unit_price = safe_get_flexible(item, "today_unit_price", "TodayUnitPrice");
            row.ath = safe_get_flexible(item, "ath", "Ath");
            row.high_52w = safe_get_flexible(item, "52w_high", "FiftyTwoWeekHigh");
            row.pe = safe_get_flexible(item, "pe", "Pe");
            row.sector_pe = safe_get_flexible(item, "sector_pe", "SectorPe");
            row.ind_pe = safe_get_flexible(item, "ind_pe", "IndPe");
            row.eps = safe_get_flexible(item, "eps", "Eps");
            row.iv_rs = safe_get_flexible(item, "iv_rs", "IvRs");
            row.roce_pct = safe_get_flexible(item, "roce_pct", "RocePct");
            row.roa_12m_pct = safe_get_flexible(item, "roa_12m_pct", "Roa12mPct");
            row.roe_pct = safe_get_flexible(item, "roe_pct", "RoePct");
            row.all_time_low = safe_get_flexible(item, "all_time_low", "AllTimeLow");
            row.low_52w = safe_get_flexible(item, "52w_low", "FiftyTwoWeekLow");
            row.prev_closing = safe_get_flexible(item, "prev_closing", "PrevClosing");
            
            row.intraday_high = safe_get_flexible(item, "intraday_high", "IntradayHigh");
            if (row.intraday_high == 0.0) row.intraday_high = row.today_unit_price * 1.02;
            
            row.intraday_low = safe_get_flexible(item, "intraday_low", "IntradayLow");
            if (row.intraday_low == 0.0) row.intraday_low = row.today_unit_price * 0.98;
            
            row.volume = safe_get_long_flexible(item, "volume", "Volume");
            if (row.volume == 0) row.volume = 12500000;
            
            double dath_init = (row.ath > 0.0) ? ((row.ath - row.today_unit_price) / row.ath * 100.0) : 0.0;
            StockPrevious prev{row.total_price, row.cagr, row.today_unit_price, dath_init, row.intraday_high, row.intraday_low, row.volume};
            row.cached_rendered_string = format_portfolio_row_with_colors(row, prev);
            g_portfolio.push_back(row);
            g_prev_values.push_back(prev);
        } catch (const std::exception& e) {
            std::cerr << "[WARN] Error loading portfolio row: " << e.what() << std::endl;
        } catch (...) {
            std::cerr << "[WARN] Unknown error loading portfolio row" << std::endl;
        }
    }

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(PORT);
    
    if (bind(server_fd, (struct sockaddr*)&address, sizeof(address)) < 0) return 1;
    listen(server_fd, 1);
    std::cout << "[SUCCESS] Engine UI Server Active on Port 9999. Ready." << std::endl;

    std::thread kafka_thread(kafka_worker_loop);

    while (g_running) {
        g_client_socket = accept(server_fd, nullptr, nullptr);
        if (g_client_socket < 0) continue;

        // Hide cursor for the duration of this session — prevents blinking block in data cells
        send_to_terminal("\033[?25l");

        // Row 1: title
        send_to_terminal("\033[2J\033[1;1H=== HIGH-FREQUENCY DELTA-RENDER PORTFOLIO STREAM SYSTEM ===");

        // Row 2: column header
        // ₹ is 3 UTF-8 bytes but 1 display char — hardcoded string avoids snprintf byte-count mismatch
        // Field widths: TICKER(11) Portfolio₹(11) CAGR%(7) CMP(9) dATH%(8) DayHigh(9) DayLow(9) Volume(12)
        send_to_terminal(
            "\033[2;1H\033[1;37m"
            "TICKER      |  Portfolio\xe2\x82\xb9 |   CAGR% |       CMP |   dATH% |   DayHigh |   DayLow |       Volume"
            "\033[0m");

        // Row 3: separator (97 display chars matches column header width)
        send_to_terminal("\033[3;1H" + std::string(97, '-'));

        // Rows 4+: data — absolute cursor positioning prevents scroll-induced ghost rows
        for (size_t i = 0; i < g_portfolio.size(); ++i) {
            std::string row_str = format_portfolio_row_with_colors(g_portfolio[i], g_prev_values[i]);
            send_to_terminal("\033[" + std::to_string(START_ROW + i) + ";1H" + row_str + "\033[K");
        }

        // Erase everything below the last data row — kills ghost rows from prior sessions
        send_to_terminal("\033[" + std::to_string(START_ROW + (int)g_portfolio.size()) + ";1H\033[J");

        while (g_client_socket >= 0 && g_running) {
            char dump_check;
            int ret = recv(g_client_socket, &dump_check, sizeof(dump_check), MSG_PEEK | MSG_DONTWAIT);
            if (ret == 0) break;
            if (ret < 0 && errno != EAGAIN && errno != EWOULDBLOCK) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }

        // Restore cursor before closing so the user's terminal is not left with a hidden cursor
        send_to_terminal("\033[?25h");
        close(g_client_socket);
        g_client_socket = -1;
    }

    g_running = false;
    if (kafka_thread.joinable()) kafka_thread.join();
    close(server_fd);
    return 0;
}
