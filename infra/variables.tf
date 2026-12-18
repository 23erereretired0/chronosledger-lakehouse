variable "location" {
  description = "Azure region. The Azure for Students policy allows 5 regions; only these 3 have Flex Consumption, Synapse, Service Bus and Event Grid."
  type        = string
  default     = "koreacentral"
  validation {
    condition     = contains(["koreacentral", "eastasia", "malaysiawest"], var.location)
    error_message = "Use koreacentral (default), eastasia or malaysiawest."
  }
}

variable "prefix" {
  description = "Short lowercase name used in every resource name."
  type        = string
  default     = "chronos"
}

variable "client_ip" {
  description = "Your public IP, opened on the Synapse firewall so you can query from Synapse Studio. ops.py sets it."
  type        = string
}

variable "team_member_object_ids" {
  description = "Entra object IDs of teammates who should query silver/gold from Synapse (read-only)."
  type        = list(string)
  default     = []
}

variable "alert_email" {
  description = "Email for the budget and pipeline-error alerts. Empty = no budget, no email (alerts still show in the portal)."
  type        = string
  default     = ""
}

variable "monthly_budget_usd" {
  description = "Resource-group budget that triggers alert emails at 50% and 100%."
  type        = number
  default     = 10
}
