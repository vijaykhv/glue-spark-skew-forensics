-- Spark SQL stage telemetry schema for AWS Glue and Databricks event logs
CREATE TABLE IF NOT EXISTS spark_stage_tasks (
    job_id STRING,
    stage_id INT,
    task_id BIGINT,
    partition_id INT,
    hot_key_bucket STRING,
    records_read BIGINT,
    shuffle_read_bytes BIGINT,
    shuffle_write_bytes BIGINT,
    disk_spill_bytes BIGINT,
    task_duration_ms BIGINT
);
