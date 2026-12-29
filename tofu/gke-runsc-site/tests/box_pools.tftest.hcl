mock_provider "google" {
  mock_data "google_compute_image" {
    defaults = {
      status = "READY"
      labels = { arch = "arm64" }
    }
  }

  mock_resource "google_service_account" {
    defaults = {
      name  = "projects/example-project/serviceAccounts/nodes@example-project.iam.gserviceaccount.com"
      email = "nodes@example-project.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id                         = "example-project"
  expected_project_id                = "example-project"
  network_id                         = "projects/example-project/global/networks/example"
  region                             = "us-east5"
  site                               = "example"
  subnet_name                        = "example"
  subnet_cidr                        = "10.0.0.0/20"
  pods_range_name                    = "pods"
  pods_cidr                          = "10.4.0.0/14"
  services_range_name                = "services"
  services_cidr                      = "10.8.0.0/20"
  cluster_name                       = "example"
  master_cidr                        = "172.16.0.0/28"
  min_master_version                 = "1.33"
  zones                              = ["us-east5-a", "us-east5-b", "us-east5-c"]
  terraform_ci_service_account_email = "ci@example-project.iam.gserviceaccount.com"
  label_domain                       = "example.com"
  image_cache_image_name             = "cache"
  runsc_preloaded_label_value        = "cache"
}

run "standard_pools_keep_their_shapes" {
  command = plan

  assert {
    condition = alltrue([
      for name, want in {
        runsc         = { machine = "c4a-standard-8", disk = null, max = 20 }
        runsc-small   = { machine = "c4a-highmem-8", disk = 150, max = 20 }
        runsc-small-2 = { machine = "c4a-highmem-8", disk = 300, max = 20 }
        runsc-small-3 = { machine = "c4a-highmem-8", disk = 650, max = 20 }
        runsc-large   = { machine = "c4a-highmem-16", disk = 400, max = 10 }
        } : jsonencode({
          name           = google_container_node_pool.box[name].name
          location       = google_container_node_pool.box[name].location
          cluster        = google_container_node_pool.box[name].cluster
          node_locations = tolist(google_container_node_pool.box[name].node_locations)
          initial        = google_container_node_pool.box[name].initial_node_count
          autoscaling    = { min = google_container_node_pool.box[name].autoscaling[0].min_node_count, max = google_container_node_pool.box[name].autoscaling[0].max_node_count }
          machine        = google_container_node_pool.box[name].node_config[0].machine_type
          image          = google_container_node_pool.box[name].node_config[0].image_type
          disk_type      = google_container_node_pool.box[name].node_config[0].disk_type
          disk           = want.disk == null ? null : google_container_node_pool.box[name].node_config[0].disk_size_gb
          account        = google_container_node_pool.box[name].node_config[0].service_account
          scopes         = tolist(google_container_node_pool.box[name].node_config[0].oauth_scopes)
          labels         = google_container_node_pool.box[name].node_config[0].labels
          gcfs           = google_container_node_pool.box[name].node_config[0].gcfs_config[0].enabled
          cache          = [for d in google_container_node_pool.box[name].node_config[0].secondary_boot_disks : { image = d.disk_image, mode = d.mode }]
          taints         = [for t in google_container_node_pool.box[name].node_config[0].taint : { key = t.key, value = t.value, effect = t.effect }]
          metadata       = google_container_node_pool.box[name].node_config[0].workload_metadata_config[0].mode
          }) == jsonencode({
          name           = name
          location       = "us-east5"
          cluster        = "example"
          node_locations = ["us-east5-a", "us-east5-b", "us-east5-c"]
          initial        = 0
          autoscaling    = { min = 0, max = want.max }
          machine        = want.machine
          image          = "COS_CONTAINERD"
          disk_type      = "hyperdisk-balanced"
          disk           = want.disk
          account        = "nodes@example-project.iam.gserviceaccount.com"
          scopes         = ["https://www.googleapis.com/auth/cloud-platform"]
          labels         = { "example.com/pool" = name, "example.com/runsc-preloaded" = "cache" }
          gcfs           = true
          cache          = [{ image = "global/images/cache", mode = "CONTAINER_IMAGE_CACHE" }]
          taints = [
            { key = "example.com/runsc", value = "true", effect = "NO_SCHEDULE" },
            { key = "startup-taint.cluster-autoscaler.kubernetes.io/runsc-not-ready", value = "true", effect = "NO_SCHEDULE" },
          ]
          metadata = "GKE_METADATA"
      })
    ])
    error_message = "A standard pool changed."
  }

  assert {
    condition = length(google_container_node_pool.box) == 5 && alltrue([
      for from, to in {
        runsc         = "runsc"
        runsc_small   = "runsc-small"
        runsc_small_2 = "runsc-small-2"
        runsc_small_3 = "runsc-small-3"
        runsc_large   = "runsc-large"
      } : length(regexall("from\\s*=\\s*google_container_node_pool\\.${from}\\s+to\\s*=\\s*google_container_node_pool\\.box\\[\"${to}\"\\]", file("node_pools.tf"))) == 1
    ])
    error_message = "Each standard pool needs a moved block from its old address."
  }

  assert {
    condition     = length(google_container_node_pool.box) == 5
    error_message = "Default inputs must add no pool."
  }

  assert {
    condition     = length(output.compute_class_manifests) == 0
    error_message = "Default inputs must output no ComputeClass."
  }
}

run "additional_pools_join_a_compute_class" {
  command = plan

  variables {
    additional_box_pools = {
      runsc-small-4 = { machine_type = "c4a-highmem-8", disk_size_gb = 650, compute_class = "box-small" }
      runsc-small-n = { machine_type = "n4a-highmem-8", disk_size_gb = 650, compute_class = "box-small" }
    }
    compute_classes = {
      box-small = { priorities = [["runsc-small-4"], ["runsc-small-n"]] }
    }
  }

  assert {
    condition = alltrue([
      for name in ["runsc-small-4", "runsc-small-n"] :
      google_container_node_pool.box[name].node_config[0].labels["cloud.google.com/compute-class"] == "box-small" &&
      [for t in google_container_node_pool.box[name].node_config[0].taint : "${t.key}=${t.value}:${t.effect}"] == [
        "example.com/runsc=true:NO_SCHEDULE",
        "startup-taint.cluster-autoscaler.kubernetes.io/runsc-not-ready=true:NO_SCHEDULE",
        "cloud.google.com/compute-class=box-small:NO_SCHEDULE",
      ]
    ])
    error_message = "A class pool must carry the class label and taint after the runsc taints."
  }

  assert {
    condition     = google_container_node_pool.box["runsc-small-n"].node_config[0].machine_type == "n4a-highmem-8"
    error_message = "The additional pool must use its own machine type."
  }

  assert {
    condition     = google_container_node_pool.box["runsc-small-3"].node_config[0].labels == tomap({ "example.com/pool" = "runsc-small-3", "example.com/runsc-preloaded" = "cache" })
    error_message = "Adding pools must not touch a standard pool."
  }

  assert {
    condition = jsonencode(output.compute_class_manifests["box-small"].spec) == jsonencode({
      priorities           = [{ nodepools = ["runsc-small-4"] }, { nodepools = ["runsc-small-n"] }]
      whenUnsatisfiable    = "DoNotScaleUp"
      nodePoolAutoCreation = { enabled = false }
      activeMigration      = { optimizeRulePriority = false, ensureAllDaemonSetPodsRunning = false }
    })
    error_message = "The ComputeClass must list the pools in order, wait when none can scale, and keep active migration off."
  }
}

run "class_pool_without_the_class_is_refused" {
  command = plan

  variables {
    additional_box_pools = {
      runsc-small-4 = { machine_type = "c4a-highmem-8", disk_size_gb = 650 }
    }
    compute_classes = {
      box-small = { priorities = [["runsc-small-4"]] }
    }
  }

  expect_failures = [output.compute_class_manifests]
}

run "additional_pool_cannot_reuse_a_standard_name" {
  command = plan

  variables {
    additional_box_pools = {
      runsc-large = { machine_type = "n4a-highmem-16", disk_size_gb = 400 }
    }
  }

  expect_failures = [google_container_node_pool.box]
}

run "additional_pool_cannot_reuse_the_system_pool" {
  command = plan

  variables {
    additional_box_pools = {
      system = { machine_type = "n4a-highmem-8", disk_size_gb = 650 }
    }
  }

  expect_failures = [google_container_node_pool.box]
}

run "additional_pool_cannot_reuse_a_candidate_pool_name" {
  command = plan

  variables {
    runsc_candidate_pools = {
      v1 = { cache_image_name = "cache-v1" }
    }
    additional_box_pools = {
      (format("runsc-cos-v1-%s", substr(sha256(jsonencode(["c4a-standard-8", "cache-v1"])), 0, 8))) = { machine_type = "n4a-highmem-8", disk_size_gb = 650 }
    }
  }

  expect_failures = [google_container_node_pool.box]
}

run "pool_zones_default_to_the_site_zones" {
  command = plan

  variables {
    additional_box_pools = {
      runsc-small-n = { machine_type = "n4a-highmem-8", disk_size_gb = 650, zones = ["us-east5-a", "us-east5-b"] }
      runsc-small-4 = { machine_type = "c4a-highmem-8", disk_size_gb = 650 }
    }
  }

  assert {
    condition = alltrue([
      for name in ["runsc", "runsc-small", "runsc-small-2", "runsc-small-3", "runsc-large", "runsc-small-4"] :
      jsonencode(google_container_node_pool.box[name].node_locations) == jsonencode(["us-east5-a", "us-east5-b", "us-east5-c"])
    ])
    error_message = "A pool without zones must use every site zone."
  }

  assert {
    condition     = jsonencode(google_container_node_pool.box["runsc-small-n"].node_locations) == jsonencode(["us-east5-a", "us-east5-b"])
    error_message = "A pool with zones must use only those zones."
  }
}

run "pool_zones_outside_the_site_are_refused" {
  command = plan

  variables {
    additional_box_pools = {
      runsc-small-n = { machine_type = "n4a-highmem-8", zones = ["us-east5-a", "us-east4-a"] }
    }
  }

  expect_failures = [google_container_node_pool.box]
}

run "only_a_pool_with_disk_performance_sets_it" {
  command = plan

  variables {
    additional_box_pools = {
      runsc-small-4 = { machine_type = "c4a-highmem-8", disk_size_gb = 650 }
      runsc-small-5 = { machine_type = "c4a-highmem-8", disk_size_gb = 650, disk_iops = 6900, disk_throughput_mibps = 600 }
    }
  }

  assert {
    condition = (
      google_container_node_pool.box["runsc-small-5"].node_config[0].boot_disk[0].provisioned_iops == 6900 &&
      google_container_node_pool.box["runsc-small-5"].node_config[0].boot_disk[0].provisioned_throughput == 600
    )
    error_message = "The pool must provision the disk performance that it names."
  }

  assert {
    condition = alltrue([
      for name in ["runsc", "runsc-small", "runsc-small-2", "runsc-small-3", "runsc-large", "runsc-small-4"] :
      try(length(google_container_node_pool.box[name].node_config[0].boot_disk), 0) == 0
    ])
    error_message = "A pool that names no disk performance must plan no boot_disk block."
  }
}

run "disk_iops_without_throughput_is_refused" {
  command = plan

  variables {
    additional_box_pools = {
      runsc-small-5 = { machine_type = "c4a-highmem-8", disk_size_gb = 650, disk_iops = 6900 }
    }
  }

  expect_failures = [var.additional_box_pools]
}
