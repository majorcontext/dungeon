locals {
  node_service_account_id = "gke-${var.site}-nodes"

  node_service_account_roles = [
    "roles/logging.logWriter",
    "roles/monitoring.metricWriter",
    "roles/monitoring.viewer",
    "roles/stackdriver.resourceMetadata.writer",
    "roles/artifactregistry.reader",
  ]
}

resource "google_service_account" "gke_nodes" {
  project      = var.project_id
  account_id   = local.node_service_account_id
  display_name = "GKE node identity (${var.site})"
  description  = "Least-privilege node service account for the ${var.cluster_name} cluster's VMs."
}

resource "google_project_iam_member" "gke_nodes" {
  for_each = toset(local.node_service_account_roles)

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.gke_nodes.email}"
}

resource "google_service_account_iam_member" "terraform_ci_actas_gke_nodes" {
  service_account_id = google_service_account.gke_nodes.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${var.terraform_ci_service_account_email}"
}

resource "time_sleep" "gke_nodes_grants_propagation" {
  depends_on = [
    google_service_account_iam_member.terraform_ci_actas_gke_nodes,
    google_project_iam_member.gke_nodes,
  ]
  create_duration = "60s"
}
