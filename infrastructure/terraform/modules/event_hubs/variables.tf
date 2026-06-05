variable "name_prefix" {
  type        = string
  description = "Prefix applied to the Event Hubs namespace name."
}

variable "resource_group_name" {
  type        = string
  description = "Resource group that owns the namespace."
}

variable "location" {
  type        = string
  description = "Azure region."
}

variable "topics" {
  type        = list(string)
  description = "List of Event Hub names (Kafka topic equivalents) to create."
}

variable "partition_count" {
  type        = number
  default     = 4
  description = "Number of partitions per Event Hub. Must be 1–32 on Standard tier."
}

variable "retention_days" {
  type        = number
  default     = 7
  description = "Message retention in days (1–7 on Standard tier)."
}

variable "tags" {
  type        = map(string)
  default     = {}
  description = "Tags applied to every resource in this module."
}
