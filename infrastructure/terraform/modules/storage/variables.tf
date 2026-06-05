variable "name_prefix" {
  type        = string
  description = "Prefix applied to all resource names (e.g. adherence-dev)."
}

variable "resource_group_name" {
  type        = string
  description = "Resource group that owns the storage account."
}

variable "location" {
  type        = string
  description = "Azure region."
}

variable "containers" {
  type        = list(string)
  description = "Names of the blob/ADLS Gen2 containers to create."
}

variable "tags" {
  type        = map(string)
  default     = {}
  description = "Tags applied to every resource in this module."
}
