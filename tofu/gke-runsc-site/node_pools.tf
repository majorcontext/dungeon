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

locals {
  builtin_box_pools = {
    runsc = {
      machine_type   = "c4a-standard-8"
      disk_size_gb   = null
      max_node_count = 20
      compute_class  = null
      zones          = null
    }
    runsc-small = {
      machine_type   = "c4a-highmem-8"
      disk_size_gb   = 150
      max_node_count = 20
      compute_class  = null
      zones          = null
    }
    runsc-small-2 = {
      machine_type   = "c4a-highmem-8"
      disk_size_gb   = 300
      max_node_count = 20
      compute_class  = null
      zones          = null
    }
    runsc-small-3 = {
      machine_type   = "c4a-highmem-8"
      disk_size_gb   = 650
      max_node_count = 20
      compute_class  = null
      zones          = null
    }
    runsc-large = {
      machine_type   = "c4a-highmem-16"
      disk_size_gb   = 400
      max_node_count = 10
      compute_class  = null
      zones          = null
    }
  }

  box_pools = merge(local.builtin_box_pools, var.additional_box_pools)

  compute_class_label = "cloud.google.com/compute-class"

  reserved_pool_names = toset(concat(
    ["system"],
    keys(local.builtin_box_pools),
    [for c in local.runsc_candidate_pools : c.name],
  ))
}

moved {
  from = google_container_node_pool.runsc
  to   = google_container_node_pool.box["runsc"]
}

moved {
  from = google_container_node_pool.runsc_small
  to   = google_container_node_pool.box["runsc-small"]
}

moved {
  from = google_container_node_pool.runsc_small_2
  to   = google_container_node_pool.box["runsc-small-2"]
}

moved {
  from = google_container_node_pool.runsc_small_3
  to   = google_container_node_pool.box["runsc-small-3"]
}

moved {
  from = google_container_node_pool.runsc_large
  to   = google_container_node_pool.box["runsc-large"]
}

resource "google_container_node_pool" "box" {
  for_each = local.box_pools

  project            = var.project_id
  location           = var.region
  cluster            = google_container_cluster.this.name
  name               = each.key
  node_locations     = coalesce(each.value.zones, var.zones)
  initial_node_count = 0

  autoscaling {
    min_node_count = 0
    max_node_count = each.value.max_node_count
  }

  node_config {
    machine_type    = each.value.machine_type
    image_type      = "COS_CONTAINERD"
    disk_type       = "hyperdisk-balanced"
    disk_size_gb    = each.value.disk_size_gb
    service_account = google_service_account.gke_nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    labels = merge(
      { "${var.label_domain}/pool" = each.key },
      var.image_cache ? { "${var.label_domain}/runsc-preloaded" = var.runsc_preloaded_label_value } : {},
      each.value.compute_class == null ? {} : { (local.compute_class_label) = each.value.compute_class },
    )

    dynamic "boot_disk" {
      for_each = lookup(each.value, "disk_iops", null) == null ? [] : [each.value]
      content {
        provisioned_iops       = boot_disk.value.disk_iops
        provisioned_throughput = boot_disk.value.disk_throughput_mibps
      }
    }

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

    dynamic "taint" {
      for_each = each.value.compute_class == null ? [] : [each.value.compute_class]
      content {
        key    = local.compute_class_label
        value  = taint.value
        effect = "NO_SCHEDULE"
      }
    }

    workload_metadata_config {
      mode = "GKE_METADATA"
    }
  }

  lifecycle {
    precondition {
      condition     = each.value.zones == null || (length(each.value.zones) > 0 && length(setsubtract(toset(each.value.zones), toset(var.zones))) == 0)
      error_message = "A pool zones list must be a non-empty subset of the site zones."
    }

    precondition {
      condition     = length(setintersection(local.reserved_pool_names, toset(keys(var.additional_box_pools)))) == 0
      error_message = "additional_box_pools must not reuse the name of a pool that the module creates."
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
