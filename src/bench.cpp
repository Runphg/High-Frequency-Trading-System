// VaR 계산 확인용 프로그램. Kafka와 MySQL 없이 실행된다.
// 1) 스레드 수를 바꿔도 결과가 똑같은지
// 2) 공식으로 구한 VaR와 얼마나 가까운지
// 3) 스레드 수별 계산 시간
//
// 실행: ./var_bench [시세 수] [스레드 수 ...]
// 예:   ./var_bench 5000 1 2 4 8 10 16

#include <omp.h>

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <vector>

#include "risk.hpp"

int main(int argc, char* argv[]) {
    const int num_ticks = (argc > 1) ? std::atoi(argv[1]) : 2000;
    std::vector<int> thread_list;
    for (int a = 2; a < argc; ++a) thread_list.push_back(std::atoi(argv[a]));
    if (thread_list.empty()) thread_list = {1, 2, 4, 8};
    if (num_ticks <= 0) {
        std::fprintf(stderr, "사용법: ./var_bench [시세 수] [스레드 수 ...]\n");
        return 1;
    }

    // producer.py와 같은 범위로 가상 시세를 만든다.
    const char* symbols[] = {"AAPL", "TSLA", "MSFT", "NVDA", "SAMSUNG"};
    std::mt19937_64 gen(2026);
    std::uniform_int_distribution<int> pick(0, 4);
    std::uniform_real_distribution<double> price(100.0, 500.0);
    std::uniform_int_distribution<int> volume(1, 100);
    std::vector<Tick> ticks(num_ticks);
    for (Tick& t : ticks) {
        t.symbol = symbols[pick(gen)];
        t.price = std::round(price(gen) * 100.0) / 100.0;
        t.volume = volume(gen);
    }

    std::printf("시세 %d건, 시세당 시나리오 %d개, 최대 스레드 %d개\n\n", num_ticks, NUM_SCENARIOS,
                omp_get_max_threads());

    std::vector<TickRisk> baseline;
    double baseline_ms = 0.0;
    bool all_same = true;

    std::printf("%8s %12s %10s %14s\n", "스레드", "계산(ms)", "속도", "결과 일치");
    for (size_t idx = 0; idx < thread_list.size(); ++idx) {
        const int threads = thread_list[idx];
        omp_set_num_threads(threads);
        std::vector<TickRisk> results;
        const double t0 = omp_get_wtime();
        compute_var_batch(ticks, 1ULL << 32, results);
        const double ms = (omp_get_wtime() - t0) * 1000.0;

        bool same = true;
        if (idx == 0) {
            baseline = results;
            baseline_ms = ms;
        } else {
            for (int i = 0; i < num_ticks; ++i) {
                if (results[i].var_99 != baseline[i].var_99 ||
                    results[i].position_value != baseline[i].position_value) {
                    same = false;
                    break;
                }
            }
        }
        all_same = all_same && same;
        std::printf("%8d %12.1f %9.2fx %14s\n", threads, ms, baseline_ms / ms,
                    idx == 0 ? "기준" : (same ? "같음" : "다름"));
    }

    // 공식으로 구한 VaR와 비교
    double sum_rel = 0.0;
    double max_rel = 0.0;
    for (int i = 0; i < num_ticks; ++i) {
        const double expected =
            analytic_var(baseline[i].position_value, daily_volatility(ticks[i].symbol));
        const double rel = std::fabs(baseline[i].var_99 - expected) / expected;
        sum_rel += rel;
        max_rel = std::max(max_rel, rel);
    }
    std::printf("\n공식 대비 오차: 평균 %.3f%%, 최대 %.3f%%\n", 100.0 * sum_rel / num_ticks,
                100.0 * max_rel);
    std::printf("스레드 수별 결과: %s\n", all_same ? "모두 같음" : "다른 결과가 있음");

    return all_same ? 0 : 2;
}
