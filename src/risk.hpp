#pragma once

#include <cstdint>
#include <string>
#include <vector>

// 시세 한 건
struct Tick {
    std::string symbol;     // 종목 코드
    double price = 0.0;     // 체결 가격
    int volume = 0;         // 체결 수량
    std::string timestamp;  // 시세 생성 시각 (ISO 8601, 없으면 빈 문자열)
};

// 시세 한 건의 위험 계산 결과
struct TickRisk {
    double position_value = 0.0;  // 포지션 금액 = 가격 x 수량
    double var_99 = 0.0;          // 하루 99% VaR: 하루 동안 이 금액 넘게 잃을 확률이 1%
};

constexpr int NUM_SCENARIOS = 100000;  // 시세 한 건당 시나리오 수
constexpr double CONFIDENCE = 0.99;    // 신뢰수준

// Kafka 메시지(JSON)를 Tick으로 바꾼다. 형식이 틀리거나 값이 잘못되면 false.
bool parse_tick(const std::string& json, Tick& out);

// 종목별 하루 변동성. 실제 데이터가 아니라 실험용으로 가정한 값이다.
double daily_volatility(const std::string& symbol);

// 배치 안의 모든 시세에 대해 VaR를 병렬로 계산한다.
// seed_base는 배치마다 다르게 주고, 시세 i번의 난수 시드는 seed_base와 i로 정한다.
// 그래서 스레드 수를 바꿔도 결과가 같다.
void compute_var_batch(const std::vector<Tick>& ticks, uint64_t seed_base,
                       std::vector<TickRisk>& results);

// 같은 가정에서 공식으로 구한 VaR. 시뮬레이션 결과를 검증할 때 쓴다.
double analytic_var(double position_value, double sigma);
