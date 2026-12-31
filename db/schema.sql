-- 결과 테이블. 관리자(root)가 만들고, worker 계정은 INSERT만 한다.

CREATE TABLE IF NOT EXISTS tick_var (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  run_id VARCHAR(40) NOT NULL,
  batch_no INT NOT NULL,
  symbol VARCHAR(16) NOT NULL,
  price DECIMAL(12,2) NOT NULL,
  volume INT NOT NULL,
  position_value DECIMAL(16,2) NOT NULL,
  var_99 DECIMAL(16,2) NOT NULL,
  tick_time DATETIME(6) NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  CHECK (price > 0), CHECK (volume > 0), CHECK (var_99 >= 0),
  INDEX idx_run_batch (run_id, batch_no)
);

CREATE TABLE IF NOT EXISTS risk_batch_log (
  id INT AUTO_INCREMENT PRIMARY KEY,
  run_id VARCHAR(40) NOT NULL,
  thread_cnt INT NOT NULL,
  batch_no INT NOT NULL,
  batch_size INT NOT NULL,
  invalid_cnt INT NOT NULL,
  compute_ms DOUBLE NOT NULL,
  db_ms DOUBLE NOT NULL,
  log_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
