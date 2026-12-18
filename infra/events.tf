# Decoupled ingestion: BlobCreated in bronze/ -> Event Grid -> Service Bus queue (+ built-in DLQ).

resource "azurerm_servicebus_namespace" "sb" {
  name                = "sb-${local.name}"
  resource_group_name = azurerm_resource_group.rg.name
  location            = azurerm_resource_group.rg.location
  sku                 = "Basic" # pay per operation, no monthly base fee; still has a dead-letter queue
  local_auth_enabled  = false   # no SAS keys: Entra ID only
  minimum_tls_version = "1.2"
  tags                = local.tags
}

resource "azurerm_servicebus_queue" "bronze_events" {
  name               = "bronze-events"
  namespace_id       = azurerm_servicebus_namespace.sb.id
  max_delivery_count = 3 # 3 failed attempts -> $DeadLetterQueue, other messages keep flowing
}

resource "azurerm_eventgrid_system_topic" "lake" {
  name                = "egst-${local.name}"
  resource_group_name = azurerm_resource_group.rg.name
  location            = azurerm_resource_group.rg.location
  source_resource_id  = azurerm_storage_account.lake.id
  topic_type          = "Microsoft.Storage.StorageAccounts"
  tags                = local.tags

  identity {
    type = "SystemAssigned" # delivers to Service Bus and dead-letters with its own identity, no keys
  }
}

resource "azurerm_eventgrid_system_topic_event_subscription" "bronze" {
  name                          = "bronze-to-servicebus"
  system_topic                  = azurerm_eventgrid_system_topic.lake.name
  resource_group_name           = azurerm_resource_group.rg.name
  event_delivery_schema         = "EventGridSchema"
  included_event_types          = ["Microsoft.Storage.BlobCreated"]
  service_bus_queue_endpoint_id = azurerm_servicebus_queue.bronze_events.id

  delivery_identity {
    type = "SystemAssigned"
  }

  # Only bronze/: the Function writes silver/gold/quarantine and must not re-trigger itself.
  subject_filter {
    subject_begins_with = "/blobServices/default/containers/bronze/"
  }

  # Only fully written blobs (ADLS also fires on the empty CreateFile before content is flushed).
  advanced_filter {
    string_in {
      key    = "data.api"
      values = ["PutBlob", "PutBlockList", "FlushWithClose"]
    }
  }

  retry_policy {
    max_delivery_attempts = 10
    event_time_to_live    = 1440
  }

  # Events Event Grid cannot deliver land in the dead-letter account (Event Grid adds its own sub-folders).
  dead_letter_identity {
    type = "SystemAssigned"
  }
  storage_blob_dead_letter_destination {
    storage_account_id          = azurerm_storage_account.deadletter.id
    storage_blob_container_name = azurerm_storage_container.deadletter.name
  }

  depends_on = [
    azurerm_role_assignment.eventgrid_sb_sender,
    azurerm_role_assignment.eventgrid_deadletter,
    azurerm_storage_container.lake,
  ]
}
