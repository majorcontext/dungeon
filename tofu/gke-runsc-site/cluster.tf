locals {
  maintenance_window_start = "2026-10-02T05:00:00Z"
  maintenance_window_end   = "2026-10-02T11:00:00Z"
  no_minor_upgrades_start  = "2026-10-02T00:00:00Z"
  no_minor_upgrades_end    = "2027-03-31T00:00:00Z"
}

resource "google_container_cluster" "this" {
  name     = var.cluster_name
  project  = var.project_id
  location = var.region

  min_master_version       = var.min_master_version
  deletion_protection      = true
  remove_default_node_pool = true
  initial_node_count       = 1
  datapath_provider        = "ADVANCED_DATAPATH"

  node_config {
    service_account = google_service_account.gke_nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
  }

  lifecycle {
    prevent_destroy = true
    ignore_changes  = [node_config]

    precondition {
      condition     = var.project_id == var.expected_project_id
      error_message = "This site must use its configured production project."
    }
  }

  workload_identity_config {
    workload_pool = "${var.project_id}.svc.id.goog"
  }

  network    = var.network_id
  subnetwork = google_compute_subnetwork.this.id

  ip_allocation_policy {
    cluster_secondary_range_name  = var.pods_range_name
    services_secondary_range_name = var.services_range_name
  }

  release_channel {
    channel = "REGULAR"
  }

  maintenance_policy {
    recurring_window {
      start_time = local.maintenance_window_start
      end_time   = local.maintenance_window_end
      recurrence = "FREQ=DAILY"
    }
    maintenance_exclusion {
      exclusion_name = "no-minor-upgrades"
      start_time     = local.no_minor_upgrades_start
      end_time       = local.no_minor_upgrades_end
      exclusion_options {
        scope = "NO_MINOR_UPGRADES"
      }
    }
  }

  private_cluster_config {
    enable_private_nodes    = true
    enable_private_endpoint = true
    master_ipv4_cidr_block  = var.master_cidr
  }

  control_plane_endpoints_config {
    dns_endpoint_config {
      allow_external_traffic = true
    }
  }

  # GKE refuses a private endpoint without authorized networks.
  master_authorized_networks_config {
    gcp_public_cidrs_access_enabled = false
  }

  monitoring_config {
    enable_components = ["SYSTEM_COMPONENTS", "STORAGE", "HPA"]
    managed_prometheus {
      enabled = true
    }
  }

  addons_config {
    gce_persistent_disk_csi_driver_config {
      enabled = true
    }
  }

  depends_on = [time_sleep.gke_nodes_grants_propagation]
}
