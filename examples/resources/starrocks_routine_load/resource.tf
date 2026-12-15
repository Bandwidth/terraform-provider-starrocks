# Load a Kafka JSON stream into an existing StarRocks table.
resource "starrocks_routine_load" "kafka_events" {
  database    = "analytics"
  name        = "kafka_events"
  table       = "events"
  source_type = "KAFKA"

  columns = "event_id, event_type, event_time"
  where   = "event_id IS NOT NULL"

  properties = {
    format                    = "json"
    jsonpaths                 = jsonencode(["$.id", "$.type", "$.time"])
    desired_concurrent_number = "3"
    max_error_number          = "100"
    max_filter_ratio          = "0.05"
    task_consume_second       = "15"
    task_timeout_second       = "60"
    strict_mode               = "true"
  }

  source_properties = {
    kafka_broker_list                = "broker1.example.net:9092,broker2.example.net:9092"
    kafka_topic                      = "events"
    "property.group.id"              = "starrocks-analytics"
    "property.kafka_default_offsets" = "OFFSET_END"
  }
}

# Load a Pulsar CSV stream into an existing StarRocks table.
resource "starrocks_routine_load" "pulsar_events" {
  database         = "analytics"
  name             = "pulsar_events"
  table            = "events"
  source_type      = "PULSAR"
  column_separator = ","
  row_delimiter    = "\n"
  columns          = "event_id, event_type, event_time"

  properties = {
    format         = "csv"
    trim_space     = "true"
    max_batch_rows = "300000"
  }

  source_properties = {
    pulsar_service_url                         = "pulsar://pulsar.example.net:6650"
    pulsar_topic                               = "persistent://public/default/events"
    pulsar_subscription                        = "starrocks-analytics"
    "property.pulsar_default_initial_position" = "POSITION_LATEST"
  }
}
