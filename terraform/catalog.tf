# =============================================================================
# Glue Data Catalog: database and tables that Athena queries
# =============================================================================

# Partition projection: dates Athena will look for (no partition registration).
# A date outside this range is silently invisible to queries.
locals {
  projection_date_range = "2020-01-01,NOW"
}

# Catalog names must be lowercase with underscores (hyphens need quoting in SQL)
resource "aws_glue_catalog_database" "drive_pipeline" {
  name        = replace(local.prefix, "-", "_")
  description = "Validated drive events and quarantined records from the drive-pipeline Glue job"
}

resource "aws_glue_catalog_table" "drives" {
  name          = "drives"
  database_name = aws_glue_catalog_database.drive_pipeline.name
  table_type    = "EXTERNAL_TABLE"

  partition_keys {
    name = "date"
    type = "date"
  }

  parameters = {
    "classification"                = "parquet"
    "projection.enabled"            = "true"
    "projection.date.type"          = "date"
    "projection.date.format"        = "yyyy-MM-dd"
    "projection.date.range"         = local.projection_date_range
    "projection.date.interval"      = "1"
    "projection.date.interval.unit" = "DAYS"
    "storage.location.template"     = "s3://${aws_s3_bucket.processed.bucket}/drives/date=$${date}"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.processed.bucket}/drives/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    columns {
      name = "event_id"
      type = "string"
    }
    columns {
      name = "session_id"
      type = "string"
    }
    columns {
      name = "vehicle_id"
      type = "string"
    }
    columns {
      name = "camera_id"
      type = "string"
    }
    columns {
      name = "frame_number"
      type = "int"
    }
    columns {
      name = "event_ts"
      type = "timestamp"
    }
    columns {
      name = "lat"
      type = "double"
    }
    columns {
      name = "lon"
      type = "double"
    }
    columns {
      name = "speed_kmh"
      type = "double"
    }
  }
}

# Rejected rows as they arrived (all strings), with the reason and when
resource "aws_glue_catalog_table" "quarantine" {
  name          = "quarantine"
  database_name = aws_glue_catalog_database.drive_pipeline.name
  table_type    = "EXTERNAL_TABLE"

  partition_keys {
    name = "date"
    type = "date"
  }

  parameters = {
    "classification"                = "parquet"
    "projection.enabled"            = "true"
    "projection.date.type"          = "date"
    "projection.date.format"        = "yyyy-MM-dd"
    "projection.date.range"         = local.projection_date_range
    "projection.date.interval"      = "1"
    "projection.date.interval.unit" = "DAYS"
    "storage.location.template"     = "s3://${aws_s3_bucket.processed.bucket}/quarantine/drives/date=$${date}"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.processed.bucket}/quarantine/drives/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    # Same field list as drives, but untyped: these values failed validation.
    # A dynamic block generates one columns block per element.
    dynamic "columns" {
      for_each = [
        "event_id", "session_id", "vehicle_id", "camera_id", "frame_number",
        "event_ts", "lat", "lon", "speed_kmh", "_corrupt_record", "reject_reason",
      ]
      content {
        name = columns.value
        type = "string"
      }
    }

    columns {
      name = "quarantine_at"
      type = "timestamp"
    }
  }
}
