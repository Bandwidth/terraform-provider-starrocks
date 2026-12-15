# Import using database.name.
terraform import starrocks_materialized_view.events_by_type analytics.events_by_type

# Copy the imported definition from terraform state show as-is. It contains
# server-rendered SQL and defaults. Set dedicated settings in configuration
# to manage them in place instead of editing their inline SQL values.
