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
        } : (
        google_container_node_pool.box[name].node_config[0].machine_type == want.machine &&
        (want.disk == null || google_container_node_pool.box[name].node_config[0].disk_size_gb == want.disk) &&
        google_container_node_pool.box[name].autoscaling[0].max_node_count == want.max &&
        google_container_node_pool.box[name].autoscaling[0].min_node_count == 0 &&
        google_container_node_pool.box[name].node_config[0].labels == tomap({
          "example.com/pool"            = name
          "example.com/runsc-preloaded" = "cache"
        }) &&
        [for t in google_container_node_pool.box[name].node_config[0].taint : t.key] == [
          "example.com/runsc",
          "startup-taint.cluster-autoscaler.kubernetes.io/runsc-not-ready",
        ]
      )
    ])
    error_message = "A standard pool changed shape."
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
