cmake_minimum_required(VERSION 3.16)
project(RealtimeRiskSystem CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# 빌드 종류를 정하지 않으면 최적화 빌드로 한다.
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

if(APPLE)
  # Apple Silicon 맥의 Homebrew 경로
  set(BREW /opt/homebrew)
  include_directories(
    ${BREW}/include
    ${BREW}/opt/mysql-client/include/mysql
    ${BREW}/opt/libomp/include)
  link_directories(
    ${BREW}/lib
    ${BREW}/opt/mysql-client/lib
    ${BREW}/opt/libomp/lib)
  # AppleClang은 OpenMP 옵션을 이렇게 넘겨야 한다.
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Xpreprocessor -fopenmp")
  set(OPENMP_LIB omp)
else()
  # 리눅스: apt install librdkafka-dev libmysqlclient-dev
  find_package(OpenMP REQUIRED)
  include_directories(/usr/include/mysql)
  set(OPENMP_LIB OpenMP::OpenMP_CXX)
endif()

# VaR 계산 부분
add_library(risk STATIC src/risk.cpp)
target_link_libraries(risk PUBLIC ${OPENMP_LIB})

# Kafka에서 시세를 받아 계산하고 MySQL에 기록하는 프로그램
add_executable(worker src/main.cpp src/db.cpp)
target_link_libraries(worker PRIVATE risk rdkafka++ mysqlclient pthread)

# Kafka와 MySQL 없이 계산만 확인하는 프로그램
add_executable(var_bench src/bench.cpp)
target_link_libraries(var_bench PRIVATE risk)
