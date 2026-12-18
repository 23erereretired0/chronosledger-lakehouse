# Read by ops.py (terraform output -json) and saved to .chronos.json. Names only, no secrets.

output "resource_group" {
  value = azurerm_resource_group.rg.name
}

output "lake_account_name" {
  value = azurerm_storage_account.lake.name
}

output "deadletter_account_name" {
  value = azurerm_storage_account.deadletter.name
}

output "function_app_name" {
  value = azurerm_function_app_flex_consumption.fn.name
}

output "servicebus_namespace" {
  value = azurerm_servicebus_namespace.sb.name
}

output "queue_name" {
  value = azurerm_servicebus_queue.bronze_events.name
}

output "synapse_workspace" {
  value = azurerm_synapse_workspace.syn.name
}

output "synapse_sql_endpoint" {
  value = azurerm_synapse_workspace.syn.connectivity_endpoints["sqlOnDemand"]
}

output "synapse_studio_url" {
  value = "https://web.azuresynapse.net?workspace=${urlencode(azurerm_synapse_workspace.syn.id)}"
}
