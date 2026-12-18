#include "db.hpp"

#include <cstdio>
#include <cstdlib>

namespace {

std::string env_or(const char* name, const char* fallback) {
    const char* v = std::getenv(name);
    return (v != nullptr && *v != '\0') ? std::string(v) : std::string(fallback);
}

// 문자열 값을 SQL에 넣을 수 있게 따옴표 처리한다.
std::string quote(MYSQL* conn, const std::string& s) {
    std::string buf(s.size() * 2 + 1, '\0');
    const unsigned long len = mysql_real_escape_string(conn, &buf[0], s.c_str(), s.size());
    buf.resize(len);
    return "'" + buf + "'";
}

bool run(MYSQL* conn, const std::string& sql, std::string& err) {
    if (mysql_real_query(conn, sql.c_str(), sql.size()) != 0) {
        err = mysql_error(conn);
        return false;
    }
    return true;
}

}  // namespace

bool load_db_config(DbConfig& cfg, std::string& err) {
    cfg.host = env_or("MYSQL_HOST", "127.0.0.1");
    cfg.port = static_cast<unsigned>(std::atoi(env_or("MYSQL_PORT", "3307").c_str()));
    cfg.user = env_or("MYSQL_USER", "");
    cfg.password = env_or("MYSQL_PASSWORD", "");
    cfg.database = env_or("MYSQL_DATABASE", "");
    if (cfg.user.empty() || cfg.password.empty() || cfg.database.empty()) {
        err = "MYSQL_USER, MYSQL_PASSWORD, MYSQL_DATABASE 환경 변수가 필요합니다. "
              "README의 실행 방법을 참고하세요.";
        return false;
    }
    return true;
}

MYSQL* db_connect(const DbConfig& cfg, std::string& err) {
    MYSQL* conn = mysql_init(nullptr);
    if (conn == nullptr) {
        err = "mysql_init 실패";
        return nullptr;
    }
    if (mysql_real_connect(conn, cfg.host.c_str(), cfg.user.c_str(), cfg.password.c_str(),
                           cfg.database.c_str(), cfg.port, nullptr, 0) == nullptr) {
        err = mysql_error(conn);
        mysql_close(conn);
        return nullptr;
    }
    mysql_set_character_set(conn, "utf8mb4");
    return conn;
}

bool db_create_tables(MYSQL* conn, std::string& err) {
    const char* tick_var =
        "CREATE TABLE IF NOT EXISTS tick_var ("
        " id BIGINT AUTO_INCREMENT PRIMARY KEY,"
        " run_id VARCHAR(40) NOT NULL,"
        " batch_no INT NOT NULL,"
        " symbol VARCHAR(16) NOT NULL,"
        " price DECIMAL(12,2) NOT NULL,"
        " volume INT NOT NULL,"
        " position_value DECIMAL(16,2) NOT NULL,"
        " var_99 DECIMAL(16,2) NOT NULL,"
        " tick_time DATETIME(6) NULL,"
        " created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,"
        " CHECK (price > 0), CHECK (volume > 0), CHECK (var_99 >= 0),"
        " INDEX idx_run_batch (run_id, batch_no)"
        ")";
    const char* batch_log =
        "CREATE TABLE IF NOT EXISTS risk_batch_log ("
        " id INT AUTO_INCREMENT PRIMARY KEY,"
        " run_id VARCHAR(40) NOT NULL,"
        " thread_cnt INT NOT NULL,"
        " batch_no INT NOT NULL,"
        " batch_size INT NOT NULL,"
        " invalid_cnt INT NOT NULL,"
        " compute_ms DOUBLE NOT NULL,"
        " db_ms DOUBLE NOT NULL,"
        " log_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP"
        ")";
    return run(conn, tick_var, err) && run(conn, batch_log, err);
}

bool db_write_results(MYSQL* conn, const std::string& run_id, int batch_no,
                      const std::vector<Tick>& ticks, const std::vector<TickRisk>& results,
                      std::string& err) {
    if (ticks.empty()) return true;
    if (ticks.size() != results.size()) {
        err = "시세 수와 결과 수가 다릅니다";
        return false;
    }

    const std::string run_q = quote(conn, run_id);
    std::string sql;
    sql.reserve(ticks.size() * 140 + 200);
    sql += "INSERT INTO tick_var "
           "(run_id, batch_no, symbol, price, volume, position_value, var_99, tick_time) VALUES ";

    char num[160];
    for (size_t i = 0; i < ticks.size(); ++i) {
        const Tick& t = ticks[i];
        const TickRisk& r = results[i];

        std::string time_q = "NULL";
        if (!t.timestamp.empty()) {
            std::string ts = t.timestamp;
            for (char& c : ts) {
                if (c == 'T') c = ' ';
            }
            time_q = quote(conn, ts);
        }

        if (i > 0) sql += ", ";
        sql += "(" + run_q + ", ";
        std::snprintf(num, sizeof(num), "%d, ", batch_no);
        sql += num;
        sql += quote(conn, t.symbol);
        std::snprintf(num, sizeof(num), ", %.2f, %d, %.2f, %.2f, ", t.price, t.volume,
                      r.position_value, r.var_99);
        sql += num;
        sql += time_q + ")";
    }

    // InnoDB에서 INSERT 한 문장은 전부 들어가거나 전부 실패한다.
    return run(conn, sql, err);
}

bool db_write_log(MYSQL* conn, const BatchLog& log, std::string& err) {
    char num[200];
    std::snprintf(num, sizeof(num), ", %d, %d, %d, %d, %.3f, %.3f)", log.thread_cnt, log.batch_no,
                  log.batch_size, log.invalid_cnt, log.compute_ms, log.db_ms);
    const std::string sql =
        "INSERT INTO risk_batch_log "
        "(run_id, thread_cnt, batch_no, batch_size, invalid_cnt, compute_ms, db_ms) VALUES (" +
        quote(conn, log.run_id) + num;
    return run(conn, sql, err);
}
