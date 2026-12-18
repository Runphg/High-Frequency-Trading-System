#pragma once

#include <mysql.h>

#include <string>
#include <vector>

#include "risk.hpp"

// MySQL 접속 정보. 코드에 적지 않고 환경 변수(.env)에서 읽는다.
struct DbConfig {
    std::string host;
    unsigned port = 3307;
    std::string user;
    std::string password;
    std::string database;
};

// 배치 하나의 처리 기록
struct BatchLog {
    std::string run_id;   // 실행 단위 구분값 (스레드 수와 시작 시각)
    int thread_cnt = 0;   // 사용한 스레드 수
    int batch_no = 0;     // 몇 번째 배치인지
    int batch_size = 0;   // 계산한 시세 건수
    int invalid_cnt = 0;  // 검증에서 빠진 시세 건수
    double compute_ms = 0.0;  // VaR 계산 시간
    double db_ms = 0.0;       // 결과 기록 시간
};

bool load_db_config(DbConfig& cfg, std::string& err);
MYSQL* db_connect(const DbConfig& cfg, std::string& err);
bool db_create_tables(MYSQL* conn, std::string& err);

// 배치의 계산 결과를 INSERT 한 번으로 tick_var에 기록한다.
bool db_write_results(MYSQL* conn, const std::string& run_id, int batch_no,
                      const std::vector<Tick>& ticks, const std::vector<TickRisk>& results,
                      std::string& err);

// 배치 처리 기록을 risk_batch_log에 한 줄 남긴다.
bool db_write_log(MYSQL* conn, const BatchLog& log, std::string& err);
