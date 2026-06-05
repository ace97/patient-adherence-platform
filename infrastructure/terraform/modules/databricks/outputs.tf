output "workspace_url" {
  value       = "https://${azurerm_databricks_workspace.this.workspace_url}"
  description = "Full HTTPS URL of the Databricks workspace. Use this as DATABRICKS_HOST in the CLI and GitHub secrets."
}

output "workspace_id" {
  value       = azurerm_databricks_workspace.this.id
  description = "Azure resource ID of the Databricks workspace."
}
