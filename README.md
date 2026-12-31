# 실시간 리스크 관리 시스템

주식 시세가 들어올 때마다 그 포지션의 하루 최대 예상 손실(99% VaR)을 10만 개 시나리오로 계산해 MySQL에 기록하는 시스템입니다. 시세는 Kafka로 받고, 계산은 C++와 OpenMP로 병렬 처리합니다.

## 구조

```
producer.py ──> Kafka (market-ticks) ──> worker (C++, OpenMP) ──> MySQL (tick_var, risk_batch_log)
 0.001초 간격      KRaft 모드, Docker       5,000건씩 받아 계산       결과 5,000건을 한 번에 기록
```

worker는 배치마다 다음 순서로 일합니다.

1. Kafka에서 시세 5,000건을 모읍니다. 10초 동안 시세가 없으면 모인 만큼만 처리합니다.
2. 형식이 틀리거나 값이 잘못된 시세(빈 종목, 0 이하의 가격과 수량)는 빼고 건수를 남깁니다.
3. 시세마다 VaR를 병렬로 계산합니다.
4. 결과 5,000건을 INSERT 한 번으로 `tick_var`에 기록하고, 계산 시간과 기록 시간을 `risk_batch_log`에 남깁니다.
5. DB 기록이 끝난 뒤에 Kafka에 읽은 위치를 저장합니다.

## VaR 계산 방법

| 항목 | 내용 |
|---|---|
| 포지션 금액 | 가격 × 수량 |
| 하루 뒤 가격 | 현재 가격 × exp(−σ²/2 + σZ), Z는 표준정규분포 난수 |
| 시나리오 | 시세 한 건마다 10만 개 |
| VaR | 10만 개 손실 중 99% 지점의 값 (하루 동안 이 금액 넘게 잃을 확률 1%) |

σ는 종목별 하루 변동성이며, 실제 데이터가 아니라 실험용으로 정한 값입니다.

| 종목 | AAPL | MSFT | NVDA | TSLA | SAMSUNG | 그 외 |
|---|---|---|---|---|---|---|
| σ | 1.8% | 1.6% | 3.2% | 3.8% | 2.0% | 2.5% |

## 설계에서 신경 쓴 점

- **스레드마다 작업 공간을 따로 둡니다.** 10만 개 손실을 담는 배열을 스레드마다 하나씩 만들고, 결과는 시세 번호에 해당하는 칸에만 씁니다. 스레드끼리 같은 메모리에 쓰지 않으므로 잠금이 없습니다 (`src/risk.cpp`).
- **스레드 수를 바꿔도 결과가 같습니다.** 시세 번호로 난수 시드를 정하기 때문에 어느 스레드가 계산해도 같은 값이 나옵니다. `var_bench`로 확인할 수 있습니다.
- **결과는 묶어서 기록합니다.** 5,000건을 INSERT 한 문장으로 넣습니다. InnoDB에서 한 문장은 전부 들어가거나 전부 실패합니다.
- **기록이 끝난 뒤에만 Kafka 위치를 저장합니다.** 기록 중에 멈추면 다시 실행했을 때 그 배치부터 처리하므로 빠지는 시세가 없습니다.
- **접속 정보는 코드에 적지 않습니다.** `.env` 파일에서 읽고, `.env`는 Git에 올리지 않습니다.
- **worker 계정은 기록을 추가만 할 수 있습니다.** 테이블은 관리자가 만들고 worker에는 INSERT 권한만 줍니다. worker 계정으로는 이미 남긴 기록을 읽거나 고치거나 지울 수 없습니다 (`db/setup.sh`).
- **Kafka와 MySQL은 이 컴퓨터에서만 접속할 수 있습니다.** 포트를 127.0.0.1에만 엽니다. Kafka 인증과 암호화는 아직 넣지 않았습니다.

## 계산 검증 (`var_bench`)

Kafka와 MySQL 없이 계산 부분만 확인하는 프로그램입니다.

- 스레드 수를 바꿔 계산한 결과가 1스레드 결과와 모두 같은지 비교합니다.
- 같은 가정에서 공식으로 구한 VaR와 비교합니다. 리눅스 2코어에서 시세 600건으로 확인했을 때 평균 오차 0.38%, 최대 오차 1.70%였습니다.

## 폴더 구조

```
src/
  risk.hpp, risk.cpp   시세 파싱과 검증, VaR 병렬 계산
  db.hpp, db.cpp       MySQL 접속, 테이블 생성, 결과 기록
  main.cpp             worker: Kafka 수신부터 기록까지
  bench.cpp            var_bench: 계산 검증과 속도 측정
db/
  schema.sql           테이블 정의
  setup.sh             테이블 생성, worker 계정 권한 설정
scripts/
  producer.py          가상 시세 생성
  check_privileges.sh  worker 계정 권한 확인
  run_experiment.sh    스레드 수별 측정
  plot_results.py      측정 결과 그래프
results/               측정 결과 (csv, 그래프, 로그)
docker-compose.yml     Kafka와 MySQL
.env.example           접속 정보 예시
```

## 실행 방법 (macOS, Apple Silicon)

```bash
# 1. 라이브러리 설치
brew install cmake librdkafka mysql-client libomp
pip3 install -r requirements.txt

# 2. 접속 정보 설정 (.env의 비밀번호를 바꿔 주세요)
cp .env.example .env

# 3. Kafka와 MySQL 실행
docker compose up -d

# 예전 버전으로 만든 데이터가 이미 있으면 한 번만 실행 (기존 기록은 남습니다)
docker compose exec mysql /docker-entrypoint-initdb.d/setup.sh

# worker 계정 권한 확인
./scripts/check_privileges.sh

# 4. 빌드
cmake -S . -B build
cmake --build build

# 5. 계산 검증 (Kafka, MySQL 필요 없음)
./build/var_bench 2000 1 2 4 8

# 6. 시세 생성 (다른 터미널)
python3 scripts/producer.py

# 7. worker 실행: 스레드 4개, 배치 5,000건, 20회
set -a; . ./.env; set +a
./build/worker 4 5000 20
```

리눅스에서는 `apt install librdkafka-dev libmysqlclient-dev`로 라이브러리를 설치하면 같은 방법으로 빌드됩니다.

## 측정 방법

```bash
# producer.py가 실행 중인 상태에서
./scripts/run_experiment.sh       # 스레드 1, 2, 4, 8, 10, 16개로 각각 20배치
python3 scripts/plot_results.py   # results/thread_scaling.png 생성
```

배치마다 VaR 계산 구간의 시간을 재고, 20배치의 평균을 비교합니다. 기록 시간은 따로 잽니다.
