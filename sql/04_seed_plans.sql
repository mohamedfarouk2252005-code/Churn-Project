CREATE TABLE IF NOT EXISTS plan_catalog (
    plan_name VARCHAR(32) NOT NULL PRIMARY KEY,
    plan_type VARCHAR(32) NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO plan_catalog (plan_name, plan_type, active) VALUES
    ('Month-to-Month', 'contract', 1),
    ('One Year', 'contract', 1),
    ('Two Year', 'contract', 1) AS incoming
ON DUPLICATE KEY UPDATE
    plan_type = incoming.plan_type,
    active = incoming.active;
