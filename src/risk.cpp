#include "risk.hpp"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstdlib>
#include <random>

namespace {

// 문자열에서 "key": 다음에 값이 시작하는 위치를 찾는다.
bool find_value_start(const std::string& s, const char* key, size_t& pos) {
    const std::string quoted = std::string("\"") + key + "\"";
    size_t p = s.find(quoted);
    if (p == std::string::npos) return false;
    p = s.find(':', p + quoted.size());
    if (p == std::string::npos) return false;
    ++p;
    while (p < s.size() && (s[p] == ' ' || s[p] == '\t')) ++p;
    pos = p;
    return p < s.size();
}

bool read_string(const std::string& s, const char* key, std::string& out, size_t max_len) {
    size_t p;
    if (!find_value_start(s, key, p) || s[p] != '"') return false;
    const size_t end = s.find('"', p + 1);
    if (end == std::string::npos || end - p - 1 > max_len) return false;
    out = s.substr(p + 1, end - p - 1);
    return true;
}

bool read_number(const std::string& s, const char* key, double& out) {
    size_t p;
    if (!find_value_start(s, key, p)) return false;
    const char* begin = s.c_str() + p;
    char* end = nullptr;
    out = std::strtod(begin, &end);
    return end != begin;
}

// 종목 코드는 영문 대문자, 숫자, 밑줄, 점, 하이픈만 허용한다.
bool valid_symbol(const std::string& s) {
    if (s.empty()) return false;
    for (unsigned char c : s) {
        if (!(std::isupper(c) || std::isdigit(c) || c == '_' || c == '.' || c == '-')) return false;
    }
    return true;
}

// 시각 문자열은 숫자와 - : . T 공백만 허용한다.
bool valid_timestamp(const std::string& s) {
    for (unsigned char c : s) {
        if (!(std::isdigit(c) || c == '-' || c == ':' || c == '.' || c == 'T' || c == ' ')) return false;
    }
    return true;
}

// 64비트 정수를 고르게 섞어 난수 시드로 쓴다 (splitmix64).
uint64_t mix_seed(uint64_t x) {
    x += 0x9E3779B97F4A7C15ULL;
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31);
}

// 표준정규분포의 1% 지점
constexpr double Z_1_PERCENT = -2.3263478740408408;

}  // namespace

bool parse_tick(const std::string& json, Tick& out) {
    double volume = 0.0;
    if (!read_string(json, "symbol", out.symbol, 16)) return false;
    if (!read_number(json, "price", out.price)) return false;
    if (!read_number(json, "volume", volume)) return false;
    if (!read_string(json, "timestamp", out.timestamp, 32) || !valid_timestamp(out.timestamp)) {
        out.timestamp.clear();
    }
    if (!valid_symbol(out.symbol)) return false;
    if (!std::isfinite(out.price) || out.price <= 0.0) return false;
    if (!std::isfinite(volume) || volume <= 0.0 || volume > 1e9 || volume != std::floor(volume)) return false;
    out.volume = static_cast<int>(volume);
    return true;
}

double daily_volatility(const std::string& symbol) {
    if (symbol == "AAPL") return 0.018;
    if (symbol == "MSFT") return 0.016;
    if (symbol == "NVDA") return 0.032;
    if (symbol == "TSLA") return 0.038;
    if (symbol == "SAMSUNG") return 0.020;
    return 0.025;
}

void compute_var_batch(const std::vector<Tick>& ticks, uint64_t seed_base,
                       std::vector<TickRisk>& results) {
    const int n = static_cast<int>(ticks.size());
    results.assign(n, TickRisk{});

    // 손실을 작은 값부터 늘어놓았을 때 99% 지점의 위치 (0부터 셈)
    const int k = static_cast<int>(std::ceil(CONFIDENCE * NUM_SCENARIOS)) - 1;

#pragma omp parallel
    {
        // 스레드마다 손실 배열을 하나씩 따로 둔다.
        // 다른 스레드와 같은 메모리를 쓰지 않으므로 잠금이 필요 없다.
        std::vector<double> losses(NUM_SCENARIOS);

#pragma omp for schedule(static)
        for (int i = 0; i < n; ++i) {
            const Tick& tick = ticks[i];
            const double value = tick.price * tick.volume;
            const double sigma = daily_volatility(tick.symbol);
            const double drift = -0.5 * sigma * sigma;

            // 시세 번호로 시드를 정한다. 어느 스레드가 맡아도 같은 난수가 나온다.
            std::mt19937_64 rng(mix_seed(seed_base + static_cast<uint64_t>(i)));
            std::normal_distribution<double> normal(0.0, 1.0);

            // 시나리오마다 하루 뒤 가격을 만들고 손실을 구한다.
            // 하루 뒤 가격 = 현재 가격 x exp(drift + sigma x Z)
            for (int s = 0; s < NUM_SCENARIOS; ++s) {
                losses[s] = value * (1.0 - std::exp(drift + sigma * normal(rng)));
            }

            // 전체를 정렬하지 않고 99% 지점의 값만 찾는다.
            std::nth_element(losses.begin(), losses.begin() + k, losses.end());

            // 결과는 i번 칸에만 쓴다. 칸이 겹치지 않으므로 잠금이 필요 없다.
            results[i].position_value = value;
            results[i].var_99 = losses[k];
        }
    }
}

double analytic_var(double position_value, double sigma) {
    const double drift = -0.5 * sigma * sigma;
    return position_value * (1.0 - std::exp(drift + sigma * Z_1_PERCENT));
}
