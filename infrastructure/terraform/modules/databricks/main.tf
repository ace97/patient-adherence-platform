resource "azurerm_databricks_workspace" "this" {
  name                = "dbw-${var.name_prefix}"
  resource_group_name = var.resource_group_name
  location            = var.location

  # Premium SKU is required for Unity Catalog, row-level security, and
  # column masking — all features this platform relies on.
  sku = "premium"

  tags = var.tags
}
