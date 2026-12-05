--liquibase formatted sql

--changeset flinklab:005-flink-job-version-parallelism
-- Besides the jar, remember the parallelism and program arguments a job was started with: when the configured
-- values change, spring-app restarts the job from a savepoint with the new values (rescale / reconfigure).
ALTER TABLE flink_job_version ADD COLUMN parallelism INT;
ALTER TABLE flink_job_version ADD COLUMN program_args VARCHAR(2000);
