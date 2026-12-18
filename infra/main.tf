# ChronosLedger - core: provider, resource group, storage (lake + function host).
# Subscription comes from the ARM_SUBSCRIPTION_ID env var (ops.py sets it from `az account show`).

terraform {
  required_version = ">= 1.6"
  required_providers {
    azurerm = { source = "hashicorp/azurerm", version = "~> 4.81" }
    random  = { source = "hashicorp/random", version = "~> 3.6" }
  }
}

provider "azurerm" {
  features {
    storage {
      data_plane_available = false # account keys are disabled; manage storage through ARM only
    }
  }
  storage_use_azuread = true # any storage data-plane call uses Entra ID, never keys

  # Register only what this project uses (the default tries dozens of providers).
  resource_provider_registrations = "none"
  resource_providers_to_register = [
    "Microsoft.Storage", "Microsoft.EventGrid", "Microsoft.ServiceBus", "Microsoft.Web",
    "Microsoft.Synapse", "Microsoft.Insights", "Microsoft.OperationalInsights", "Microsoft.Consumption",
  ]
}

data "azurerm_client_config" "me" {}

resource "random_string" "suffix" {
  length  = 5
  upper   = false
  special = false
}

locals {
  suffix          = random_string.suffix.result
  name            = "${var.prefix}-${local.suffix}"
  lake_containers = ["bronze", "silver", "gold", "quarantine", "synapse"]
  container_id    = { for c in local.lake_containers : c => "${azurerm_storage_account.lake.id}/blobServices/default/containers/${c}" }
  tags            = { project = "chronosledger", owner = "nit-calicut-hackathon" }
}

resource "azurerm_resource_group" "rg" {
  name     = "rg-${local.name}"
  location = var.location
  tags     = local.tags
}

# ---------------------------------------------------------------- data lake (ADLS Gen2)
resource "azurerm_storage_account" "lake" {
  name                            = "st${var.prefix}lake${local.suffix}"
  resource_group_name             = azurerm_resource_group.rg.name
  location                        = azurerm_resource_group.rg.location
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  access_tier                     = "Hot"
  is_hns_enabled                  = true  # ADLS Gen2: real directories, what Synapse expects
  shared_access_key_enabled       = false # no account keys / SAS: Entra ID + RBAC only
  default_to_oauth_authentication = true
  allow_nested_items_to_be_public = false
  min_tls_version                 = "TLS1_2"
  public_network_access_enabled   = true # Synapse serverless reads it without private endpoints (cost)
  tags                            = local.tags
}

resource "azurerm_storage_container" "lake" {
  for_each              = toset(local.lake_containers)
  name                  = each.key
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# ---------------------------------------------------------------- function host storage
# Separate account: the Functions host needs broad rights on its own storage; keep them off the lake.
resource "azurerm_storage_account" "func" {
  name                            = "st${var.prefix}fn${local.suffix}"
  resource_group_name             = azurerm_resource_group.rg.name
  location                        = azurerm_resource_group.rg.location
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  shared_access_key_enabled       = false
  default_to_oauth_authentication = true
  allow_nested_items_to_be_public = false
  min_tls_version                 = "TLS1_2"
  tags                            = local.tags
}

resource "azurerm_storage_container" "deployments" {
  name                  = "deployments"
  storage_account_id    = azurerm_storage_account.func.id
  container_access_type = "private"
}

# Event Grid dead letters (events it could not deliver to Service Bus). A separate tiny account because
# Event Grid only accepts an account-scoped role for managed-identity dead-lettering: giving it the
# whole lake would let it write bronze/silver/gold. This way it can write here and nowhere else.
resource "azurerm_storage_account" "deadletter" {
  name                            = "st${var.prefix}dl${local.suffix}"
  resource_group_name             = azurerm_resource_group.rg.name
  location                        = azurerm_resource_group.rg.location
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  shared_access_key_enabled       = false
  default_to_oauth_authentication = true
  allow_nested_items_to_be_public = false
  min_tls_version                 = "TLS1_2"
  tags                            = local.tags
}

resource "azurerm_storage_container" "deadletter" {
  name                  = "eventgrid-deadletter"
  storage_account_id    = azurerm_storage_account.deadletter.id
  container_access_type = "private"
}
