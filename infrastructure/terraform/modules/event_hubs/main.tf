resource "azurerm_eventhub_namespace" "this" {
  name                = "${var.name_prefix}-ns"
  location            = var.location
  resource_group_name = var.resource_group_name
  sku                 = "Standard" # Standard is required for Kafka protocol support
  capacity            = 1

  tags = var.tags
}

# One Event Hub per Kafka topic. Topic names like "pharmacy.refills" are valid
# Azure Event Hub names (dots are allowed).
resource "azurerm_eventhub" "this" {
  for_each            = toset(var.topics)
  name                = each.value
  namespace_name      = azurerm_eventhub_namespace.this.name
  resource_group_name = var.resource_group_name
  partition_count     = var.partition_count
  message_retention   = var.retention_days
}

# Shared access policy used by the data generator and Databricks to connect.
resource "azurerm_eventhub_namespace_authorization_rule" "send_listen" {
  name                = "send-listen"
  namespace_name      = azurerm_eventhub_namespace.this.name
  resource_group_name = var.resource_group_name
  listen              = true
  send                = true
  manage              = false
}
