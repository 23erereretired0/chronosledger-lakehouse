# Serverless compute: Python Function on Flex Consumption, one instance (single writer), managed identity.

resource "azurerm_log_analytics_workspace" "logs" {
  name                = "log-${local.name}"
  resource_group_name = azurerm_resource_group.rg.name
  location            = azurerm_resource_group.rg.location
  sku                 = "PerGB2018"
  retention_in_days   = 30
  daily_quota_gb      = 0.5 # cost cap on log ingestion
  tags                = local.tags
}

resource "azurerm_application_insights" "ai" {
  name                = "appi-${local.name}"
  resource_group_name = azurerm_resource_group.rg.name
  location            = azurerm_resource_group.rg.location
  workspace_id        = azurerm_log_analytics_workspace.logs.id
  application_type    = "other"
  tags                = local.tags
}

resource "azurerm_service_plan" "fn" {
  name                = "asp-${local.name}"
  resource_group_name = azurerm_resource_group.rg.name
  location            = azurerm_resource_group.rg.location
  os_type             = "Linux"
  sku_name            = "FC1" # Flex Consumption: pay per execution, scales to zero
  tags                = local.tags
}

resource "azurerm_function_app_flex_consumption" "fn" {
  name                        = "func-${local.name}"
  resource_group_name         = azurerm_resource_group.rg.name
  location                    = azurerm_resource_group.rg.location
  service_plan_id             = azurerm_service_plan.fn.id
  storage_container_type      = "blobContainer"
  storage_container_endpoint  = "${azurerm_storage_account.func.primary_blob_endpoint}${azurerm_storage_container.deployments.name}"
  storage_authentication_type = "SystemAssignedIdentity"
  runtime_name                = "python"
  runtime_version             = "3.11"
  maximum_instance_count      = 1    # single writer: no two batches ever write the lake at once
  instance_memory_in_mb       = 2048 # DuckDB uses up to 1500 MB, then spills to disk
  https_only                  = true
  tags                        = local.tags

  identity {
    type = "SystemAssigned"
  }

  site_config {
    application_insights_connection_string = azurerm_application_insights.ai.connection_string
  }

  # Names only - no keys, connection strings or passwords. Every connection uses the managed identity.
  # azurerm writes AzureWebJobsStorage as a connection string with an EMPTY key (keys are disabled);
  # the host then fails with 403 AuthenticationFailed. Blank it so the host uses __accountName + identity.
  # Side effect: every `terraform plan` shows this one setting as a change (Azure drops empty values); harmless.
  app_settings = {
    AzureWebJobsStorage                           = ""
    AzureWebJobsStorage__accountName              = azurerm_storage_account.func.name
    ServiceBusConnection__fullyQualifiedNamespace = "${azurerm_servicebus_namespace.sb.name}.servicebus.windows.net"
    LAKE_ACCOUNT_NAME                             = azurerm_storage_account.lake.name
    SB_MAX_DELIVERY                               = tostring(azurerm_servicebus_queue.bronze_events.max_delivery_count)
    DUCKDB_MEMORY_LIMIT                           = "1500MB"
  }
}
