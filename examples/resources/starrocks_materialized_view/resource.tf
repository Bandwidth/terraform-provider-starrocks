# Asynchronous materialized view over an existing StarRocks table partitioned by event_day.
resource "starrocks_materialized_view" "events_by_type" {
  database = "analytics"
  name     = "events_by_type"

  # Update refresh behavior and retention without replacing the view.
  refresh_schedule              = "SCHEDULE EVERY (INTERVAL 1 HOUR)"
  partition_refresh_strategy    = "strict"
  partition_refresh_number      = 4
  auto_refresh_partitions_limit = 7
  partition_ttl                 = "30 DAY"

  # Replica count is set at creation on StarRocks 4.1.1.
  replication_num = 1

  definition = <<-SQL
    COMMENT 'Counts events by day and type'
    PARTITION BY event_day
    DISTRIBUTED BY HASH(event_type) BUCKETS 1
    REFRESH DEFERRED MANUAL
    AS SELECT event_day, event_type, COUNT(*) AS event_count
    FROM analytics.events
    GROUP BY event_day, event_type
  SQL
}
