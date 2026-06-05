variable "name_prefix" {
  type        = string
  description = "Prefix applied to the Databricks workspace name."
}

variable "resource_group_name" {
  type        = string
  description = "Resource group that owns the workspace."
}

variable "location" {
  type        = string
  description = "Azure region."
}

variable "storage_account_id" {
  type        = string
  description = "Resource ID of the ADLS Gen2 account. Passed in so Databricks and storage are linked (used for managed identities / UC metastore)."
}

variable "tags" {
  type        = map(string)
  default     = {}
  description = "Tags applied to every resource in this module."
}
