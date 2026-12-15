# A logical view over an existing StarRocks table.
resource "starrocks_view" "active_events" {
  database = "analytics"
  name     = "active_events"
  comment  = "Events that have not been archived"
  security = "INVOKER"

  columns = [
    { name = "event_id", comment = "Unique event identifier" },
    { name = "event_type" },
  ]

  query = <<-SQL
    SELECT id, event_type
    FROM analytics.events
    WHERE archived = false
  SQL
}
