# Least privilege: every role is scoped to one container or one queue. Nobody gets account-level
# Contributor or keys. Identities: you (deployer/uploader), the Function, Event Grid, Synapse, teammates.
# One account-scoped role: Event Grid on its own dead-letter account (Event Grid requires that scope).

locals {
  me      = data.azurerm_client_config.me.object_id
  readers = { for pair in setproduct(distinct(concat([local.me], var.team_member_object_ids)), ["silver", "gold", "quarantine"]) : "${pair[0]}/${pair[1]}" => pair }
  fn_id   = azurerm_function_app_flex_consumption.fn.identity[0].principal_id
}

# ---- you: upload batches to bronze, send the poison demo message, query silver/gold/quarantine
resource "azurerm_role_assignment" "me_bronze_writer" {
  scope                = local.container_id["bronze"]
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = local.me
}

resource "azurerm_role_assignment" "me_queue_sender" {
  scope                = azurerm_servicebus_queue.bronze_events.id
  role_definition_name = "Azure Service Bus Data Sender"
  principal_id         = local.me
}

# The demo website (web/) starts every run from an empty lake, so the operator may clear these
# three containers. Container scope only; teammates stay read-only.
resource "azurerm_role_assignment" "me_demo_reset" {
  for_each             = toset(["silver", "gold", "quarantine"])
  scope                = local.container_id[each.key]
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = local.me
}

resource "azurerm_role_assignment" "readers" { # you + teammates; Synapse uses the caller's identity
  for_each             = local.readers
  scope                = local.container_id[each.value[1]]
  role_definition_name = "Storage Blob Data Reader"
  principal_id         = each.value[0]
}

# ---- Function: read bronze, write silver/gold/quarantine, receive from the queue, own its host storage
resource "azurerm_role_assignment" "fn_bronze_reader" {
  scope                = local.container_id["bronze"]
  role_definition_name = "Storage Blob Data Reader"
  principal_id         = local.fn_id
}

resource "azurerm_role_assignment" "fn_lake_writer" {
  for_each             = toset(["silver", "gold", "quarantine"])
  scope                = local.container_id[each.key]
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = local.fn_id
}

resource "azurerm_role_assignment" "fn_queue_receiver" {
  scope                = azurerm_servicebus_queue.bronze_events.id
  role_definition_name = "Azure Service Bus Data Receiver"
  principal_id         = local.fn_id
}

resource "azurerm_role_assignment" "fn_host_storage" {
  scope                = azurerm_storage_account.func.id
  role_definition_name = "Storage Blob Data Owner"
  principal_id         = local.fn_id
}

# ---- Event Grid: send to the queue, write dead-lettered events to the dead-letter account
resource "azurerm_role_assignment" "eventgrid_sb_sender" {
  scope                = azurerm_servicebus_queue.bronze_events.id
  role_definition_name = "Azure Service Bus Data Sender"
  principal_id         = azurerm_eventgrid_system_topic.lake.identity[0].principal_id
}

# Event Grid validates dead-letter permission at storage-ACCOUNT scope, so it gets its own small
# account (main.tf) instead of a role on the whole lake.
resource "azurerm_role_assignment" "eventgrid_deadletter" {
  scope                = azurerm_storage_account.deadletter.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_eventgrid_system_topic.lake.identity[0].principal_id
}

# You can read the dead-lettered events (portal / az storage blob list --auth-mode login).
resource "azurerm_role_assignment" "me_deadletter_reader" {
  scope                = azurerm_storage_account.deadletter.id
  role_definition_name = "Storage Blob Data Reader"
  principal_id         = local.me
}

# ---- Synapse workspace: its own metadata container only
resource "azurerm_role_assignment" "synapse_fs" {
  scope                = local.container_id["synapse"]
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_synapse_workspace.syn.identity[0].principal_id
}
