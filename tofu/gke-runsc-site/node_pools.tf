resource "google_container_node_pool" "system" {
  project        = var.project_id
  location       = var.region
  cluster        = google_container_cluster.this.name
  name           = "system"
  node_locations = var.zones
  node_count     = 1

  node_config {
    machine_type    = "e2-standard-4"
    service_account = google_service_account.gke_nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]

    workload_metadata_config {
      mode = "GKE_METADATA"
    }
  }
}

resource "google_container_node_pool" "runsc" {
  project            = var.project_id
  location           = var.region
  cluster            = google_container_cluster.this.name
  name               = "runsc"
  node_locations     = var.zones
  initial_node_count = 0

  autoscaling {
    min_node_count = 0
    max_node_count = 20
  }

  node_config {
    machine_type    = "c4a-standard-8"
    image_type      = "COS_CONTAINERD"
    disk_type       = "hyperdisk-balanced"
    service_account = google_service_account.gke_nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    labels = merge(
      { "${var.label_domain}/pool" = "runsc" },
      var.image_cache ? { "${var.label_domain}/runsc-preloaded" = var.runsc_preloaded_label_value } : {},
    )

    gcfs_config {
      enabled = true
    }

    dynamic "secondary_boot_disks" {
      for_each = var.image_cache ? [1] : []
      content {
        disk_image = "global/images/${var.image_cache_image_name}"
        mode       = "CONTAINER_IMAGE_CACHE"
      }
    }

    taint {
      key    = "${var.label_domain}/runsc"
      value  = "true"
      effect = "NO_SCHEDULE"
    }

    taint {
      key    = "startup-taint.cluster-autoscaler.kubernetes.io/runsc-not-ready"
      value  = "true"
      effect = "NO_SCHEDULE"
    }

    workload_metadata_config {
      mode = "GKE_METADATA"
    }
  }
}

resource "google_container_node_pool" "runsc_small" {
  project            = var.project_id
  location           = var.region
  cluster            = google_container_cluster.this.name
  name               = "runsc-small"
  node_locations     = var.zones
  initial_node_count = 0

  autoscaling {
    min_node_count = 0
    max_node_count = 20
  }

  node_config {
    machine_type    = "c4a-highmem-8"
    image_type      = "COS_CONTAINERD"
    disk_type       = "hyperdisk-balanced"
    disk_size_gb    = 150
    service_account = google_service_account.gke_nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    labels = merge(
      { "${var.label_domain}/pool" = "runsc-small" },
      var.image_cache ? { "${var.label_domain}/runsc-preloaded" = var.runsc_preloaded_label_value } : {},
    )

    gcfs_config {
      enabled = true
    }

    dynamic "secondary_boot_disks" {
      for_each = var.image_cache ? [1] : []
      content {
        disk_image = "global/images/${var.image_cache_image_name}"
        mode       = "CONTAINER_IMAGE_CACHE"
      }
    }

    taint {
      key    = "${var.label_domain}/runsc"
      value  = "true"
      effect = "NO_SCHEDULE"
    }

    taint {
      key    = "startup-taint.cluster-autoscaler.kubernetes.io/runsc-not-ready"
      value  = "true"
      effect = "NO_SCHEDULE"
    }

    workload_metadata_config {
      mode = "GKE_METADATA"
    }
  }
}

resource "google_container_node_pool" "runsc_small_2" {
  project            = var.project_id
  location           = var.region
  cluster            = google_container_cluster.this.name
  name               = "runsc-small-2"
  node_locations     = var.zones
  initial_node_count = 0

  autoscaling {
    min_node_count = 0
    max_node_count = 20
  }

  node_config {
    machine_type    = "c4a-highmem-8"
    image_type      = "COS_CONTAINERD"
    disk_type       = "hyperdisk-balanced"
    disk_size_gb    = 300
    service_account = google_service_account.gke_nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    labels = merge(
      { "${var.label_domain}/pool" = "runsc-small-2" },
      var.image_cache ? { "${var.label_domain}/runsc-preloaded" = var.runsc_preloaded_label_value } : {},
    )

    gcfs_config {
      enabled = true
    }

    dynamic "secondary_boot_disks" {
      for_each = var.image_cache ? [1] : []
      content {
        disk_image = "global/images/${var.image_cache_image_name}"
        mode       = "CONTAINER_IMAGE_CACHE"
      }
    }

    taint {
      key    = "${var.label_domain}/runsc"
      value  = "true"
      effect = "NO_SCHEDULE"
    }

    taint {
      key    = "startup-taint.cluster-autoscaler.kubernetes.io/runsc-not-ready"
      value  = "true"
      effect = "NO_SCHEDULE"
    }

    workload_metadata_config {
      mode = "GKE_METADATA"
    }
  }
}

# A new pool, because a change of disk_size_gb replaces every node of a pool
# and evicts the workloads on them.
resource "google_container_node_pool" "runsc_small_3" {
  project            = var.project_id
  location           = var.region
  cluster            = google_container_cluster.this.name
  name               = "runsc-small-3"
  node_locations     = var.zones
  initial_node_count = 0

  autoscaling {
    min_node_count = 0
    max_node_count = 20
  }

  node_config {
    machine_type    = "c4a-highmem-8"
    image_type      = "COS_CONTAINERD"
    disk_type       = "hyperdisk-balanced"
    disk_size_gb    = 650
    service_account = google_service_account.gke_nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    labels = merge(
      { "${var.label_domain}/pool" = "runsc-small-3" },
      var.image_cache ? { "${var.label_domain}/runsc-preloaded" = var.runsc_preloaded_label_value } : {},
    )

    gcfs_config {
      enabled = true
    }

    dynamic "secondary_boot_disks" {
      for_each = var.image_cache ? [1] : []
      content {
        disk_image = "global/images/${var.image_cache_image_name}"
        mode       = "CONTAINER_IMAGE_CACHE"
      }
    }

    taint {
      key    = "${var.label_domain}/runsc"
      value  = "true"
      effect = "NO_SCHEDULE"
    }

    taint {
      key    = "startup-taint.cluster-autoscaler.kubernetes.io/runsc-not-ready"
      value  = "true"
      effect = "NO_SCHEDULE"
    }

    workload_metadata_config {
      mode = "GKE_METADATA"
    }
  }
}

# Two large sandboxes per node: 7 CPU and 24 GiB each, plus 32 GiB of ephemeral
# storage and a 50 GiB scratch disk when diskless. The 400 GB boot disk leaves
# about 232 GiB allocatable.
resource "google_container_node_pool" "runsc_large" {
  project            = var.project_id
  location           = var.region
  cluster            = google_container_cluster.this.name
  name               = "runsc-large"
  node_locations     = var.zones
  initial_node_count = 0

  autoscaling {
    min_node_count = 0
    max_node_count = 10
  }

  node_config {
    machine_type    = "c4a-highmem-16"
    image_type      = "COS_CONTAINERD"
    disk_type       = "hyperdisk-balanced"
    disk_size_gb    = 400
    service_account = google_service_account.gke_nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    labels = merge(
      { "${var.label_domain}/pool" = "runsc-large" },
      var.image_cache ? { "${var.label_domain}/runsc-preloaded" = var.runsc_preloaded_label_value } : {},
    )

    gcfs_config {
      enabled = true
    }

    dynamic "secondary_boot_disks" {
      for_each = var.image_cache ? [1] : []
      content {
        disk_image = "global/images/${var.image_cache_image_name}"
        mode       = "CONTAINER_IMAGE_CACHE"
      }
    }

    taint {
      key    = "${var.label_domain}/runsc"
      value  = "true"
      effect = "NO_SCHEDULE"
    }

    taint {
      key    = "startup-taint.cluster-autoscaler.kubernetes.io/runsc-not-ready"
      value  = "true"
      effect = "NO_SCHEDULE"
    }

    workload_metadata_config {
      mode = "GKE_METADATA"
    }
  }
}

locals {
  runsc_candidate_pools = {
    for version, c in var.runsc_candidate_pools : version => merge(c, {
      name = "runsc-cos-${version}-${substr(sha256(jsonencode(c.disk_size_gb == null ? [c.machine_type, c.cache_image_name] : [c.machine_type, c.cache_image_name, c.disk_size_gb])), 0, 8)}"
    })
  }
}

data "google_compute_image" "runsc_candidate_cache" {
  for_each = local.runsc_candidate_pools

  project = var.project_id
  name    = each.value.cache_image_name
}

resource "google_container_node_pool" "runsc_candidate" {
  for_each = local.runsc_candidate_pools

  project            = var.project_id
  location           = var.region
  cluster            = google_container_cluster.this.name
  name               = each.value.name
  node_locations     = var.zones
  initial_node_count = 0

  autoscaling {
    total_min_node_count = 0
    total_max_node_count = each.value.max_node_count
    location_policy      = "ANY"
  }

  node_config {
    machine_type    = each.value.machine_type
    image_type      = "COS_CONTAINERD"
    disk_type       = "hyperdisk-balanced"
    disk_size_gb    = each.value.disk_size_gb
    service_account = google_service_account.gke_nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    labels = {
      "${var.label_domain}/pool"            = "runsc-candidate"
      "${var.label_domain}/runsc-candidate" = each.key
      "${var.label_domain}/runsc-preloaded" = data.google_compute_image.runsc_candidate_cache[each.key].image_id
    }

    taint {
      key    = "${var.label_domain}/runsc-candidate"
      value  = each.key
      effect = "NO_SCHEDULE"
    }

    taint {
      key    = "${var.label_domain}/runsc"
      value  = "true"
      effect = "NO_SCHEDULE"
    }

    taint {
      key    = "startup-taint.cluster-autoscaler.kubernetes.io/runsc-not-ready"
      value  = "true"
      effect = "NO_SCHEDULE"
    }

    gcfs_config {
      enabled = true
    }

    secondary_boot_disks {
      disk_image = "global/images/${each.value.cache_image_name}"
      mode       = "CONTAINER_IMAGE_CACHE"
    }

    workload_metadata_config {
      mode = "GKE_METADATA"
    }
  }

  lifecycle {
    precondition {
      condition     = data.google_compute_image.runsc_candidate_cache[each.key].status == "READY"
      error_message = "The candidate cache image must be READY."
    }

    precondition {
      condition     = lookup(data.google_compute_image.runsc_candidate_cache[each.key].labels, "arch", "") == "arm64"
      error_message = "The candidate cache image label arch must be arm64."
    }
  }
}
