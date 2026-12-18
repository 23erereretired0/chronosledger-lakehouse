# SQL serving: Synapse workspace, SERVERLESS pool only (pay per TB scanned).
# Never add azurerm_synapse_sql_pool or azurerm_synapse_spark_pool: they bill by the hour.

resource "azurerm_synapse_workspace" "syn" {
  name                                 = "syn-${local.name}"
  resource_group_name                  = azurerm_resource_group.rg.name
  location                             = azurerm_resource_group.rg.location
  storage_data_lake_gen2_filesystem_id = "https://${azurerm_storage_account.lake.name}.dfs.core.windows.net/synapse"
  azuread_authentication_only          = true # Entra ID only: no SQL admin password anywhere
  managed_virtual_network_enabled      = false
  public_network_access_enabled        = true
  tags                                 = local.tags

  identity {
    type = "SystemAssigned"
  }

  # Azure fills in a default login name ("sqladminuser", no password; unusable with Entra-only auth).
  # Without this, every plan would destroy and recreate the workspace.
  lifecycle {
    ignore_changes = [sql_administrator_login]
  }

  depends_on = [azurerm_storage_container.lake]
}

resource "azurerm_synapse_workspace_aad_admin" "me" {
  synapse_workspace_id = azurerm_synapse_workspace.syn.id
  login                = "chronos-admin"
  object_id            = data.azurerm_client_config.me.object_id
  tenant_id            = data.azurerm_client_config.me.tenant_id
}

resource "azurerm_synapse_firewall_rule" "client" {
  name                 = "AllowClientIP"
  synapse_workspace_id = azurerm_synapse_workspace.syn.id
  start_ip_address     = var.client_ip
  end_ip_address       = var.client_ip
}
