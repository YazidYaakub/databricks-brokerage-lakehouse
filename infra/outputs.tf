output "job_id" {
  value = databricks_job.run.id
}

output "workspace_url" {
  value = azurerm_databricks_workspace.this.workspace_url
}

output "results_path" {
  value = "${databricks_volume.files.volume_path}/results.json"
}
