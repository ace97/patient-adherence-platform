terraform {
  required_version = ">= 1.5.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.90"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.36"
    }
  }
  backend "azurerm" {
    # Configured via -backend-config in CI
  }
}

provider "azurerm" {
  features {}
}

# ---------------------------------------------------------------------------
# Variables
# ---------------------------------------------------------------------------

variable "subscription_id" {
  type    = string
  default = ""
}

variable "tenant_id" {
  type    = string
  default = ""
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "location" {
  type    = string
  default = "canadacentral"
}

variable "project" {
  type    = string
  default = "adherence"
}

locals {
  name_prefix = "${var.project}-${var.environment}"
  tags = {
    Project     = var.project
    Environment = var.environment
    ManagedBy   = "Terraform"
    Owner       = "data-platform"
  }
}

# ---------------------------------------------------------------------------
# Resource group
# ---------------------------------------------------------------------------

resource "azurerm_resource_group" "this" {
  name     = "rg-${local.name_prefix}"
  location = var.location
  tags     = local.tags
}

# ---------------------------------------------------------------------------
# Modules
# ---------------------------------------------------------------------------

module "storage" {
  source              = "../../modules/storage"
  name_prefix         = local.name_prefix
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  containers          = ["bronze", "silver", "gold", "checkpoints", "landing", "unity-catalog"]
  tags                = local.tags
}

module "event_hubs" {
  source              = "../../modules/event_hubs"
  name_prefix         = local.name_prefix
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  topics              = ["pharmacy.refills", "patient.app_events", "hcp.engagements"]
  partition_count     = 4
  retention_days      = 7
  tags                = local.tags
}

module "databricks" {
  source              = "../../modules/databricks"
  name_prefix         = local.name_prefix
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  storage_account_id  = module.storage.account_id
  tags                = local.tags
}

# ---------------------------------------------------------------------------
# Key Vault
# ---------------------------------------------------------------------------

data "azurerm_client_config" "current" {}

resource "azurerm_key_vault" "this" {
  name                = "kv-${local.name_prefix}"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  tenant_id           = data.azurerm_client_config.current.tenant_id
  sku_name            = "standard"

  # Allow the principal running Terraform (CI service principal or your user)
  # to set secrets so the post-apply secret-population step works.
  access_policy {
    tenant_id = data.azurerm_client_config.current.tenant_id
    object_id = data.azurerm_client_config.current.object_id

    secret_permissions = ["Get", "List", "Set", "Delete", "Purge"]
  }

  tags = local.tags
}

# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------

output "databricks_workspace_url"  { value = module.databricks.workspace_url }
output "event_hubs_namespace"      { value = module.event_hubs.namespace }
output "storage_account"           { value = module.storage.account_name }
output "key_vault_name"            { value = azurerm_key_vault.this.name }
output "key_vault_uri"             { value = azurerm_key_vault.this.vault_uri }
