# Cost and observability guardrails: lifecycle tiering, budget, pipeline-error and DLQ alerts.

# Lifecycle runs once a day. Only plain files: never put Delta tables (silver/, gold/, quarantine/rows/)
# under a delete rule, or their _delta_log would point at deleted files.
resource "azurerm_storage_management_policy" "lake" {
  storage_account_id = azurerm_storage_account.lake.id

  rule {
    name    = "bronze-tiering"
    enabled = true
    filters {
      prefix_match = ["bronze/"]
      blob_types   = ["blockBlob"]
    }
    actions {
      base_blob {
        tier_to_cool_after_days_since_modification_greater_than    = 30
        tier_to_archive_after_days_since_modification_greater_than = 90
        delete_after_days_since_modification_greater_than          = 365
      }
    }
  }

  rule {
    name    = "rejected-files-expiry"
    enabled = true
    filters {
      prefix_match = ["quarantine/files/"]
      blob_types   = ["blockBlob"]
    }
    actions {
      base_blob {
        delete_after_days_since_modification_greater_than = 90
      }
    }
  }
}

resource "azurerm_storage_management_policy" "deadletter" {
  storage_account_id = azurerm_storage_account.deadletter.id

  rule {
    name    = "deadletter-expiry"
    enabled = true
    filters {
      blob_types = ["blockBlob"]
    }
    actions {
      base_blob {
        delete_after_days_since_modification_greater_than = 90
      }
    }
  }
}

resource "azurerm_monitor_action_group" "email" {
  count               = var.alert_email == "" ? 0 : 1
  name                = "ag-${local.name}"
  resource_group_name = azurerm_resource_group.rg.name
  short_name          = "chronos"
  tags                = local.tags

  email_receiver {
    name          = "team"
    email_address = var.alert_email
  }
}

# Fires when a batch fails or a file/message is rejected (i.e. something went to the DLQ).
resource "azurerm_monitor_scheduled_query_rules_alert_v2" "pipeline_errors" {
  name                 = "alert-${local.name}-pipeline-errors"
  resource_group_name  = azurerm_resource_group.rg.name
  location             = azurerm_resource_group.rg.location
  scopes               = [azurerm_application_insights.ai.id]
  severity             = 2
  evaluation_frequency = "PT15M"
  window_duration      = "PT15M"
  description          = "A ChronosLedger batch failed or a file/message was rejected to the DLQ."
  tags                 = local.tags

  criteria {
    query                   = <<-KQL
      traces
      | where message has "\"event\": \"batch_failed\"" or message has "\"event\": \"file_rejected\""
    KQL
    time_aggregation_method = "Count"
    operator                = "GreaterThan"
    threshold               = 0
  }

  dynamic "action" {
    for_each = azurerm_monitor_action_group.email
    content {
      action_groups = [action.value.id]
    }
  }
}

# Fires when anything sits in the queue's dead-letter sub-queue (message failed 3 deliveries).
resource "azurerm_monitor_metric_alert" "dlq" {
  name                = "alert-${local.name}-dlq"
  resource_group_name = azurerm_resource_group.rg.name
  scopes              = [azurerm_servicebus_namespace.sb.id]
  severity            = 2
  frequency           = "PT5M"
  window_size         = "PT15M"
  description         = "A message landed in the bronze-events dead-letter queue."
  tags                = local.tags

  criteria {
    metric_namespace = "Microsoft.ServiceBus/namespaces"
    metric_name      = "DeadletteredMessages"
    aggregation      = "Maximum"
    operator         = "GreaterThan"
    threshold        = 0

    dimension {
      name     = "EntityName"
      operator = "Include"
      values   = [azurerm_servicebus_queue.bronze_events.name]
    }
  }

  dynamic "action" {
    for_each = azurerm_monitor_action_group.email
    content {
      action_group_id = action.value.id
    }
  }
}

# Budgets may not be supported on every offer type; it is only created when alert_email is set.
resource "azurerm_consumption_budget_resource_group" "budget" {
  count             = var.alert_email == "" ? 0 : 1
  name              = "budget-${local.name}"
  resource_group_id = azurerm_resource_group.rg.id
  amount            = var.monthly_budget_usd
  time_grain        = "Monthly"

  time_period {
    start_date = formatdate("YYYY-MM-01'T'00:00:00Z", timestamp())
  }

  notification {
    enabled        = true
    threshold      = 50
    operator       = "GreaterThan"
    threshold_type = "Actual"
    contact_emails = [var.alert_email]
  }

  notification {
    enabled        = true
    threshold      = 100
    operator       = "GreaterThan"
    threshold_type = "Actual"
    contact_emails = [var.alert_email]
  }

  lifecycle {
    ignore_changes = [time_period]
  }
}
