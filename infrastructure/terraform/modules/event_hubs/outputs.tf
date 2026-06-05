output "namespace" {
  value       = azurerm_eventhub_namespace.this.name
  description = "Event Hubs namespace name. Used to build the Kafka bootstrap server: <namespace>.servicebus.windows.net:9093"
}

output "namespace_id" {
  value       = azurerm_eventhub_namespace.this.id
  description = "Full resource ID of the Event Hubs namespace."
}

output "send_listen_connection_string" {
  value       = azurerm_eventhub_namespace_authorization_rule.send_listen.primary_connection_string
  sensitive   = true
  description = "Connection string for the send+listen SAS policy. Store this in Key Vault."
}
