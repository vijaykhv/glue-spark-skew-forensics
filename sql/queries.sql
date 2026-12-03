-- Identify stages where tail latency exceeds 4x median with heavy spill
SELECT
    stage_id,
    COUNT(*) AS task_count,
    SUM(records_read) AS total_records,
    SUM(shuffle_read_bytes) AS total_shuffle_bytes,
    SUM(disk_spill_bytes) AS total_spill_bytes,
    MAX(task_duration_ms) * 1.0 / NULLIF(AVG(task_duration_ms), 0) AS max_to_mean_ratio
FROM spark_stage_tasks
GROUP BY stage_id
HAVING MAX(task_duration_ms) * 1.0 / NULLIF(AVG(task_duration_ms), 0) > 4.0
ORDER BY total_spill_bytes DESC;
