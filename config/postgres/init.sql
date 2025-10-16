-- ============================================================
-- PostgreSQL Initialization Script for Audit Logging
-- ============================================================
-- This script creates sample tables for testing Debezium CDC
-- ============================================================

-- Create audit schema
CREATE SCHEMA IF NOT EXISTS audit;

-- Sample table: user_activities
CREATE TABLE IF NOT EXISTS audit.user_activities (
    id SERIAL PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    action VARCHAR(100) NOT NULL,
    resource VARCHAR(255),
    ip_address INET,
    user_agent TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    metadata JSONB
);

-- Sample table: transaction_logs
CREATE TABLE IF NOT EXISTS audit.transaction_logs (
    id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(100) UNIQUE NOT NULL,
    user_id VARCHAR(50) NOT NULL,
    amount DECIMAL(15, 2),
    currency VARCHAR(3) DEFAULT 'USD',
    status VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Sample table: system_events
CREATE TABLE IF NOT EXISTS audit.system_events (
    id SERIAL PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL,
    severity VARCHAR(20),
    message TEXT,
    source VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes for performance
CREATE INDEX idx_user_activities_user_id ON audit.user_activities(user_id);
CREATE INDEX idx_user_activities_created_at ON audit.user_activities(created_at);
CREATE INDEX idx_transaction_logs_user_id ON audit.transaction_logs(user_id);
CREATE INDEX idx_transaction_logs_created_at ON audit.transaction_logs(created_at);
CREATE INDEX idx_system_events_event_type ON audit.system_events(event_type);
CREATE INDEX idx_system_events_created_at ON audit.system_events(created_at);

-- Insert sample data for testing
INSERT INTO audit.user_activities (user_id, action, resource, ip_address, user_agent, metadata) VALUES
    ('user001', 'LOGIN', '/api/auth/login', '192.168.1.100', 'Mozilla/5.0', '{"device": "desktop", "browser": "chrome"}'),
    ('user002', 'VIEW', '/api/dashboard', '192.168.1.101', 'Mozilla/5.0', '{"device": "mobile", "browser": "safari"}'),
    ('user001', 'UPDATE', '/api/profile', '192.168.1.100', 'Mozilla/5.0', '{"fields_changed": ["email", "phone"]}');

INSERT INTO audit.transaction_logs (transaction_id, user_id, amount, currency, status) VALUES
    ('TXN001', 'user001', 1500.00, 'USD', 'SUCCESS'),
    ('TXN002', 'user002', 2300.50, 'USD', 'PENDING'),
    ('TXN003', 'user001', 500.00, 'USD', 'FAILED');

INSERT INTO audit.system_events (event_type, severity, message, source) VALUES
    ('STARTUP', 'INFO', 'Application started successfully', 'app-server-1'),
    ('DATABASE_CONNECTION', 'INFO', 'Connected to PostgreSQL', 'app-server-1'),
    ('API_ERROR', 'ERROR', 'Failed to process request', 'app-server-2');

-- Grant permissions for Debezium replication user
-- Note: This will be created by Debezium connector automatically
-- But we prepare the schema permissions here

GRANT USAGE ON SCHEMA audit TO audituser;
GRANT SELECT ON ALL TABLES IN SCHEMA audit TO audituser;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA audit TO audituser;
ALTER DEFAULT PRIVILEGES IN SCHEMA audit GRANT SELECT ON TABLES TO audituser;
ALTER DEFAULT PRIVILEGES IN SCHEMA audit GRANT SELECT ON SEQUENCES TO audituser;

-- Enable replica identity for CDC (important for Debezium)
ALTER TABLE audit.user_activities REPLICA IDENTITY FULL;
ALTER TABLE audit.transaction_logs REPLICA IDENTITY FULL;
ALTER TABLE audit.system_events REPLICA IDENTITY FULL;

-- Create trigger for updated_at timestamp
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER update_transaction_logs_updated_at
    BEFORE UPDATE ON audit.transaction_logs
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Success message
DO $$
BEGIN
    RAISE NOTICE 'Database initialization completed successfully!';
    RAISE NOTICE 'Tables created: user_activities, transaction_logs, system_events';
    RAISE NOTICE 'Sample data inserted for testing';
END $$;
