// 실시간 리스크 관리 worker
// Kafka에서 시세를 배치 단위로 받아 시세마다 하루 99% VaR를 계산하고 MySQL에 기록한다.
//
// 실행: ./worker [스레드 수] [배치 크기] [배치 횟수]
// 예:   ./worker 4 5000 20

#include <librdkafka/rdkafkacpp.h>
#include <omp.h>

#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "db.hpp"
#include "risk.hpp"

namespace {

int arg_or(int argc, char* argv[], int index, int fallback) {
    return (argc > index) ? std::atoi(argv[index]) : fallback;
}

std::string env_or(const char* name, const char* fallback) {
    const char* v = std::getenv(name);
    return (v != nullptr && *v != '\0') ? std::string(v) : std::string(fallback);
}

// 실행 단위 구분값. 예: t4-20261218-181500
std::string make_run_id(int threads) {
    char buf[32];
    const std::time_t now = std::time(nullptr);
    std::strftime(buf, sizeof(buf), "%Y%m%d-%H%M%S", std::localtime(&now));
    return "t" + std::to_string(threads) + "-" + buf;
}

}  // namespace

int main(int argc, char* argv[]) {
    const int threads = arg_or(argc, argv, 1, 4);         // 계산에 쓸 스레드 수
    const int batch_size = arg_or(argc, argv, 2, 5000);   // 한 번에 모을 시세 건수
    const int max_batches = arg_or(argc, argv, 3, 20);    // 처리하고 끝낼 배치 횟수
    if (threads <= 0 || batch_size <= 0 || max_batches <= 0) {
        std::cerr << "사용법: ./worker [스레드 수] [배치 크기] [배치 횟수]" << std::endl;
        return 1;
    }
    omp_set_num_threads(threads);

    // 1. MySQL 연결
    std::string err;
    DbConfig db_cfg;
    if (!load_db_config(db_cfg, err)) {
        std::cerr << err << std::endl;
        return 1;
    }
    MYSQL* conn = db_connect(db_cfg, err);
    if (conn == nullptr) {
        std::cerr << "MySQL 연결 실패: " << err << std::endl;
        return 1;
    }
    if (!db_create_tables(conn, err)) {
        std::cerr << "테이블 생성 실패: " << err << std::endl;
        mysql_close(conn);
        return 1;
    }

    // 2. Kafka consumer 설정
    // 읽은 위치는 자동으로 저장하지 않고, DB 기록이 끝난 뒤에 직접 저장한다.
    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    const std::string bootstrap = env_or("KAFKA_BOOTSTRAP", "127.0.0.1:9092");
    if (conf->set("bootstrap.servers", bootstrap, err) != RdKafka::Conf::CONF_OK ||
        conf->set("group.id", "risk-worker-t" + std::to_string(threads), err) != RdKafka::Conf::CONF_OK ||
        conf->set("enable.auto.commit", "false", err) != RdKafka::Conf::CONF_OK ||
        conf->set("auto.offset.reset", "latest", err) != RdKafka::Conf::CONF_OK) {
        std::cerr << "Kafka 설정 실패: " << err << std::endl;
        mysql_close(conn);
        return 1;
    }
    std::unique_ptr<RdKafka::KafkaConsumer> consumer(RdKafka::KafkaConsumer::create(conf.get(), err));
    if (!consumer) {
        std::cerr << "Kafka consumer 생성 실패: " << err << std::endl;
        mysql_close(conn);
        return 1;
    }
    const std::vector<std::string> topics = {"market-ticks"};
    if (consumer->subscribe(topics) != RdKafka::ERR_NO_ERROR) {
        std::cerr << "토픽 구독 실패" << std::endl;
        mysql_close(conn);
        return 1;
    }

    const std::string run_id = make_run_id(threads);
    std::cout << "실행 " << run_id << ": 스레드 " << threads << "개, 배치 " << batch_size
              << "건, " << max_batches << "회, 시세당 시나리오 " << NUM_SCENARIOS << "개" << std::endl;

    int done = 0;
    double total_compute_ms = 0.0;
    double total_db_ms = 0.0;
    long total_rows = 0;
    long total_invalid = 0;
    bool waiting_notice = false;
    int exit_code = 0;

    std::vector<Tick> ticks;
    std::vector<TickRisk> results;
    ticks.reserve(batch_size);

    while (done < max_batches) {
        // 3. 시세 모으기와 검증
        // 배치 크기만큼 찰 때까지 받는다. 10초 동안 시세가 없으면 모인 만큼만 처리한다.
        ticks.clear();
        int invalid = 0;
        int idle_ms = 0;
        while (static_cast<int>(ticks.size()) + invalid < batch_size) {
            std::unique_ptr<RdKafka::Message> msg(consumer->consume(100));
            if (msg->err() == RdKafka::ERR_NO_ERROR) {
                idle_ms = 0;
                const std::string payload(static_cast<const char*>(msg->payload()), msg->len());
                Tick tick;
                if (parse_tick(payload, tick)) {
                    ticks.push_back(std::move(tick));
                } else {
                    ++invalid;
                }
            } else if (msg->err() == RdKafka::ERR__TIMED_OUT) {
                idle_ms += 100;
                if (idle_ms >= 10000) break;
            } else if (msg->err() != RdKafka::ERR__PARTITION_EOF) {
                std::cerr << "Kafka 오류: " << msg->errstr() << std::endl;
            }
        }
        if (ticks.empty()) {
            if (!waiting_notice) {
                std::cout << "시세를 기다리는 중입니다. producer.py가 실행 중인지 확인하세요." << std::endl;
                waiting_notice = true;
            }
            continue;
        }

        const int batch_no = done + 1;

        // 4. VaR 병렬 계산. 이 구간의 시간을 스레드 수별로 비교한다.
        const double t0 = omp_get_wtime();
        compute_var_batch(ticks, static_cast<uint64_t>(batch_no) << 32, results);
        const double compute_ms = (omp_get_wtime() - t0) * 1000.0;

        // 5. 결과를 INSERT 한 번으로 기록
        const double t1 = omp_get_wtime();
        if (!db_write_results(conn, run_id, batch_no, ticks, results, err)) {
            // 기록에 실패하면 Kafka 위치를 저장하지 않고 멈춘다. 다시 실행하면 이 시세부터 처리한다.
            std::cerr << "결과 기록 실패: " << err << std::endl;
            exit_code = 1;
            break;
        }
        const double db_ms = (omp_get_wtime() - t1) * 1000.0;

        BatchLog log;
        log.run_id = run_id;
        log.thread_cnt = threads;
        log.batch_no = batch_no;
        log.batch_size = static_cast<int>(ticks.size());
        log.invalid_cnt = invalid;
        log.compute_ms = compute_ms;
        log.db_ms = db_ms;
        if (!db_write_log(conn, log, err)) {
            std::cerr << "처리 기록 실패: " << err << std::endl;
        }

        // 6. DB 기록이 끝난 뒤에 Kafka에 읽은 위치를 저장한다.
        const RdKafka::ErrorCode commit_err = consumer->commitSync();
        if (commit_err != RdKafka::ERR_NO_ERROR) {
            std::cerr << "Kafka 위치 저장 실패: " << RdKafka::err2str(commit_err) << std::endl;
        }

        ++done;
        total_compute_ms += compute_ms;
        total_db_ms += db_ms;
        total_rows += static_cast<long>(ticks.size());
        total_invalid += invalid;

        std::cout << "[" << done << "/" << max_batches << "] 시세 " << ticks.size()
                  << "건 | 계산 " << compute_ms << " ms | 기록 " << db_ms << " ms";
        if (invalid > 0) std::cout << " | 제외 " << invalid << "건";
        std::cout << std::endl;
    }

    if (done > 0) {
        const double avg_compute = total_compute_ms / done;
        const double avg_db = total_db_ms / done;
        std::cout << "\n완료: 스레드 " << threads << "개, 배치 " << done << "회, 기록 "
                  << total_rows << "건, 제외 " << total_invalid << "건" << std::endl;
        std::cout << "배치당 평균 계산 " << avg_compute << " ms, 평균 기록 " << avg_db << " ms"
                  << std::endl;
        // 측정 스크립트가 읽는 줄: threads,batch_size,batches,avg_compute_ms,avg_db_ms
        std::cout << "RESULT," << threads << "," << batch_size << "," << done << "," << avg_compute
                  << "," << avg_db << std::endl;
    }

    consumer->close();
    mysql_close(conn);
    return exit_code;
}
