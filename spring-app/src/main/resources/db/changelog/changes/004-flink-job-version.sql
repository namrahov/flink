--liquibase formatted sql

--changeset flinklab:004-flink-job-version
-- Which build of flink-job.jar each long-running job was last started with. When the jar on disk differs,
-- spring-app upgrades the job automatically (stop with savepoint, start the new jar from it).
CREATE TABLE flink_job_version (
    job_name VARCHAR(100) PRIMARY KEY,
    jar_sha256 VARCHAR(64) NOT NULL,
    flink_job_id VARCHAR(64) NOT NULL,
    deployed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
