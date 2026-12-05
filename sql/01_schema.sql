CREATE TABLE IF NOT EXISTS customers_current_state (
    customer_id VARCHAR(20) NOT NULL PRIMARY KEY,
    gender VARCHAR(16) NOT NULL,
    age INT NULL,
    under_30 VARCHAR(3) NOT NULL,
    senior_citizen VARCHAR(3) NOT NULL,
    married VARCHAR(3) NOT NULL,
    dependents VARCHAR(3) NOT NULL,
    number_of_dependents INT NOT NULL,
    city VARCHAR(120) NOT NULL,
    referred_a_friend VARCHAR(3) NOT NULL,
    number_of_referrals INT NOT NULL,
    tenure_in_months INT NOT NULL,
    offer VARCHAR(32) NULL,
    phone_service VARCHAR(3) NOT NULL,
    avg_monthly_long_distance_charges DOUBLE NOT NULL,
    multiple_lines VARCHAR(3) NOT NULL,
    internet_service VARCHAR(3) NOT NULL,
    internet_type VARCHAR(32) NULL,
    avg_monthly_gb_download INT NOT NULL,
    premium_tech_support VARCHAR(3) NOT NULL,
    streaming_tv VARCHAR(3) NOT NULL,
    streaming_movies VARCHAR(3) NOT NULL,
    streaming_music VARCHAR(3) NOT NULL,
    unlimited_data VARCHAR(3) NOT NULL,
    contract VARCHAR(32) NOT NULL,
    paperless_billing VARCHAR(3) NOT NULL,
    payment_method VARCHAR(32) NOT NULL,
    monthly_charge DOUBLE NOT NULL,
    total_charges DOUBLE NULL,
    total_refunds DOUBLE NOT NULL,
    total_extra_data_charges INT NOT NULL,
    total_long_distance_charges DOUBLE NOT NULL,
    total_revenue DOUBLE NOT NULL,
    satisfaction_score INT NOT NULL,
    customer_status VARCHAR(16) NOT NULL,
    churn_label VARCHAR(3) NOT NULL,
    churn_score INT NOT NULL,
    cltv INT NOT NULL,
    churn_category VARCHAR(64) NULL,
    churn_reason VARCHAR(128) NULL,
    customer_service_calls_1m INT NOT NULL,
    customer_service_calls_3m INT NOT NULL,
    income INT NOT NULL,
    churn_date DATE NULL,
    calls_1m INT NOT NULL,
    calls_3m INT NOT NULL,
    sms_1m INT NOT NULL,
    sms_3m INT NOT NULL,
    purchases_1m INT NOT NULL,
    purchases_3m INT NOT NULL,
    data_usage_gb_1m DOUBLE NOT NULL,
    data_usage_gb_3m INT NOT NULL,
    event_timestamp DATETIME(3) NOT NULL,
    age_group VARCHAR(16) NOT NULL,
    tenure_group VARCHAR(16) NOT NULL,
    calls_trend DOUBLE NULL,
    sms_trend DOUBLE NULL,
    purchases_trend DOUBLE NULL,
    data_usage_trend DOUBLE NULL,
    cs_calls_trend DOUBLE NULL,
    risk_score INT NOT NULL,
    risk_level VARCHAR(8) NOT NULL,
    risk_reasons VARCHAR(1024) NOT NULL,
    updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Staging contains one deduplicated micro-batch before the state upsert.
CREATE TABLE IF NOT EXISTS stg_customers LIKE customers_current_state;

CREATE TABLE IF NOT EXISTS dlq_errors (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    customer_id VARCHAR(20) NULL,
    error_code VARCHAR(64) NOT NULL,
    error_reason VARCHAR(255) NOT NULL,
    source_topic VARCHAR(64) NOT NULL DEFAULT 'churn.dlq',
    event_timestamp DATETIME(3) NULL,
    raw_payload LONGTEXT NULL,
    failed_at_timestamp DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_dlq_error_code (error_code),
    INDEX idx_dlq_failed_at (failed_at_timestamp)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS customer_risk_flags (
    customer_id VARCHAR(20) NOT NULL,
    flag_code VARCHAR(64) NOT NULL,
    points SMALLINT NOT NULL,
    captured_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (customer_id, flag_code),
    CONSTRAINT fk_risk_flags_customer FOREIGN KEY (customer_id)
        REFERENCES customers_current_state(customer_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS churn_by_plan (
    contract VARCHAR(32) NOT NULL, customer_status VARCHAR(16) NOT NULL,
    risk_level VARCHAR(8) NOT NULL, customer_count BIGINT NOT NULL,
    churned_count BIGINT NOT NULL, avg_monthly_charge DECIMAL(14,4) NULL,
    avg_risk_score DECIMAL(14,4) NULL, generated_at DATETIME(3) NOT NULL,
    PRIMARY KEY (contract, customer_status, risk_level)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS churn_by_age_group (
    age_group VARCHAR(16) NOT NULL, risk_level VARCHAR(8) NOT NULL,
    customer_count BIGINT NOT NULL, churned_count BIGINT NOT NULL,
    avg_risk_score DECIMAL(14,4) NULL, generated_at DATETIME(3) NOT NULL,
    PRIMARY KEY (age_group, risk_level)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS churn_by_complaint (
    support_engagement_tier VARCHAR(24) NOT NULL, risk_level VARCHAR(8) NOT NULL,
    customer_count BIGINT NOT NULL, avg_cs_calls_1m DECIMAL(14,4) NULL,
    avg_cs_calls_trend DECIMAL(14,4) NULL, zero_purchases_3m_customers BIGINT NOT NULL,
    generated_at DATETIME(3) NOT NULL,
    PRIMARY KEY (support_engagement_tier, risk_level)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS churn_by_plan_change (
    contract VARCHAR(32) NOT NULL, offer VARCHAR(32) NOT NULL,
    risk_level VARCHAR(8) NOT NULL, customer_count BIGINT NOT NULL,
    churned_count BIGINT NOT NULL, avg_risk_score DECIMAL(14,4) NULL,
    generated_at DATETIME(3) NOT NULL,
    PRIMARY KEY (contract, offer, risk_level)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS cs_calls_windowed (
    support_engagement_tier VARCHAR(24) NOT NULL, risk_level VARCHAR(8) NOT NULL,
    customer_count BIGINT NOT NULL, avg_cs_calls_1m DECIMAL(14,4) NULL,
    avg_cs_calls_3m DECIMAL(14,4) NULL, avg_cs_calls_trend DECIMAL(14,4) NULL,
    generated_at DATETIME(3) NOT NULL,
    PRIMARY KEY (support_engagement_tier, risk_level)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
