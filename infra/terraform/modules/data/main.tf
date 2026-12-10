# DynamoDB tables for the slot store. On-demand billing: no capacity to plan, and a
# flash crowd is never throttled by provisioned capacity (only by per-partition limits,
# which is what E1's concentrated workload is meant to find).

resource "aws_dynamodb_table" "this" {
  for_each     = var.tables
  name         = "${var.name}-${replace(each.key, "_", "-")}"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = each.value.hash_key
  range_key    = each.value.range_key

  attribute {
    name = each.value.hash_key
    type = "S"
  }

  dynamic "attribute" {
    for_each = each.value.range_key == null ? [] : [each.value.range_key]
    content {
      name = attribute.value
      type = "S"
    }
  }

  dynamic "ttl" {
    for_each = each.value.ttl_attribute == null ? [] : [each.value.ttl_attribute]
    content {
      attribute_name = ttl.value
      enabled        = true
    }
  }

  # Experiment tables: easy to tear down, nothing left behind
  deletion_protection_enabled = false

  tags = { Name = "${var.name}-${each.key}" }
}

# Most-accessed partition keys, per minute, in CloudWatch
resource "aws_dynamodb_contributor_insights" "this" {
  for_each   = var.contributor_insights ? { for k, t in var.tables : k => t if t.contributor_insights } : {}
  table_name = aws_dynamodb_table.this[each.key].name
}
