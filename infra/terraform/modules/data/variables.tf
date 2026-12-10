variable "name" {
  type        = string
  description = "Name prefix for the tables"
}

variable "tables" {
  type = map(object({
    hash_key             = string
    range_key            = optional(string)
    ttl_attribute        = optional(string)
    contributor_insights = optional(bool, false)
  }))
  description = "Table key => key schema. All key attributes are strings."
}

variable "contributor_insights" {
  type        = bool
  description = "Turn on Contributor Insights for tables that ask for it"
}
