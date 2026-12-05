--liquibase formatted sql

--changeset flinklab:003-flink-savepoints
-- Savepoints taken by spring-app; when a job is started, it is restored from its newest savepoint.
CREATE TABLE flink_savepoint (
    id BIGSERIAL PRIMARY KEY,
    job_name VARCHAR(100) NOT NULL,
    flink_job_id VARCHAR(64) NOT NULL,
    location VARCHAR(1000) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX idx_flink_savepoint_job ON flink_savepoint (job_name, created_at DESC);
