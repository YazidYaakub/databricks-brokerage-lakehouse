resource "random_string" "suffix" {
  length  = 6
  upper   = false
  special = false
}

resource "azurerm_resource_group" "this" {
  name     = "brokerage-lakehouse"
  location = var.location
}

resource "time_static" "budget_start" {}

resource "azurerm_consumption_budget_subscription" "this" {
  name            = "brokerage-lakehouse"
  subscription_id = "/subscriptions/${var.subscription_id}"
  amount          = var.budget_usd
  time_grain      = "Monthly"

  time_period {
    start_date = formatdate("YYYY-MM-01'T'00:00:00Z", time_static.budget_start.rfc3339)
  }

  dynamic "notification" {
    for_each = [50, 80, 100]
    content {
      operator      = "GreaterThan"
      threshold     = notification.value
      contact_roles = ["Owner"]
    }
  }
}

# --- Workspace ---

resource "azurerm_databricks_workspace" "this" {
  name                        = "brokerage-lakehouse"
  resource_group_name         = azurerm_resource_group.this.name
  location                    = azurerm_resource_group.this.location
  sku                         = "premium"
  managed_resource_group_name = "brokerage-lakehouse-managed"

  # Nothing that costs money starts before the budget alerts exist.
  depends_on = [azurerm_consumption_budget_subscription.this]
}

# --- Storage, reached by Unity Catalog through a managed identity ---

resource "azurerm_storage_account" "lake" {
  name                            = "brokerage${random_string.suffix.result}"
  resource_group_name             = azurerm_resource_group.this.name
  location                        = azurerm_resource_group.this.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  is_hns_enabled                  = true
  allow_nested_items_to_be_public = false
}

resource "azurerm_storage_container" "lake" {
  name               = "lake"
  storage_account_id = azurerm_storage_account.lake.id
}

resource "azurerm_databricks_access_connector" "lake" {
  name                = "brokerage-lakehouse"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  identity {
    type = "SystemAssigned"
  }
}

resource "azurerm_role_assignment" "lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.lake.identity[0].principal_id
}

resource "databricks_storage_credential" "lake" {
  name = "brokerage-lake-${random_string.suffix.result}"
  azure_managed_identity {
    access_connector_id = azurerm_databricks_access_connector.lake.id
  }
  force_destroy = true
  depends_on    = [azurerm_role_assignment.lake]
}

resource "databricks_external_location" "lake" {
  name            = "brokerage-lake-${random_string.suffix.result}"
  url             = "abfss://${azurerm_storage_container.lake.name}@${azurerm_storage_account.lake.name}.dfs.core.windows.net/"
  credential_name = databricks_storage_credential.lake.name
  force_destroy   = true
}

# --- Catalog: tables and files both live in our own storage ---

resource "databricks_catalog" "this" {
  name          = "brokerage"
  storage_root  = "${databricks_external_location.lake.url}tables"
  force_destroy = true
}

resource "databricks_schema" "ops" {
  catalog_name  = databricks_catalog.this.name
  name          = "ops"
  comment       = "Landing area, stream checkpoints and run logs"
  force_destroy = true
}

resource "databricks_volume" "files" {
  catalog_name     = databricks_catalog.this.name
  schema_name      = databricks_schema.ops.name
  name             = "files"
  volume_type      = "EXTERNAL"
  storage_location = "${databricks_external_location.lake.url}files"
}

resource "databricks_file" "wheel" {
  source = var.wheel
  path   = "${databricks_volume.files.volume_path}/wheels/${filemd5(var.wheel)}/${basename(var.wheel)}"
}

# --- Job: the days one after another, then the checker ---

locals {
  arguments = [
    "--catalog", databricks_catalog.this.name,
    "--files", databricks_volume.files.volume_path,
    "--pairs", join(",", var.pairs),
    "--late-pair", var.late.pair,
    "--late-day", var.late.day,
  ]
}

resource "databricks_job" "run" {
  name                = "Replay the month"
  performance_target  = "STANDARD"
  timeout_seconds     = 3 * 60 * 60
  max_concurrent_runs = 1

  parameter {
    name    = "days"
    default = jsonencode(var.days)
  }

  environment {
    environment_key = "default"
    spec {
      environment_version = "5"
      dependencies        = [databricks_file.wheel.path]
    }
  }

  task {
    task_key        = "generate"
    environment_key = "default"
    timeout_seconds = 30 * 60
    python_wheel_task {
      package_name = "brokerage"
      entry_point  = "brokerage-job"
      parameters   = concat(["generate", "--days", "{{job.parameters.days}}"], local.arguments)
    }
  }

  task {
    task_key = "days"
    depends_on {
      task_key = "generate"
    }
    for_each_task {
      inputs      = "{{job.parameters.days}}"
      concurrency = 1
      task {
        task_key        = "day"
        environment_key = "default"
        timeout_seconds = 30 * 60
        max_retries     = 1
        python_wheel_task {
          package_name = "brokerage"
          entry_point  = "brokerage-job"
          parameters   = concat(["day", "--day", "{{input}}"], local.arguments)
        }
      }
    }
  }

  task {
    task_key        = "late"
    environment_key = "default"
    timeout_seconds = 30 * 60
    max_retries     = 1
    depends_on {
      task_key = "days"
    }
    python_wheel_task {
      package_name = "brokerage"
      entry_point  = "brokerage-job"
      parameters   = concat(["late"], local.arguments)
    }
  }

  task {
    task_key        = "results"
    environment_key = "default"
    timeout_seconds = 15 * 60
    depends_on {
      task_key = "late"
    }
    python_wheel_task {
      package_name = "brokerage"
      entry_point  = "brokerage-job"
      parameters   = concat(["results"], local.arguments)
    }
  }
}
