terraform {
  required_version = ">= 1.9"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 5.16"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.149"
    }
  }
}

provider "azurerm" {
  features {
    databricks_workspace {
      # Without this, Azure keeps the workspace's managed resource group and its storage.
      force_delete = true
    }
  }
  subscription_id = var.subscription_id
}

provider "databricks" {
  host                        = azurerm_databricks_workspace.this.workspace_url
  azure_workspace_resource_id = azurerm_databricks_workspace.this.id
  auth_type                   = "azure-cli"
}
