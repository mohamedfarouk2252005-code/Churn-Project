CREATE INDEX idx_state_risk_level ON customers_current_state (risk_level);
CREATE INDEX idx_state_risk_score ON customers_current_state (risk_score);
CREATE INDEX idx_state_customer_status ON customers_current_state (customer_status);
CREATE INDEX idx_state_event_timestamp ON customers_current_state (event_timestamp);
CREATE INDEX idx_state_contract ON customers_current_state (contract);
CREATE INDEX idx_state_age_group ON customers_current_state (age_group);
