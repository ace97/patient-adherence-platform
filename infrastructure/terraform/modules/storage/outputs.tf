output "account_id" {
  value       = azurerm_storage_account.this.id
  description = "Full resource ID of the ADLS Gen2 storage account."
}

output "account_name" {
  value       = azurerm_storage_account.this.name
  description = "Storage account name (used in abfss:// URIs inside notebooks)."
}
