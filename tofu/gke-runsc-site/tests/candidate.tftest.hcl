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
  runsc_candidate_pools = {
    v1 = { cache_image_name = "cache-v1", max_node_count = 1 }
  }
}

run "candidate_node_cap_spans_every_zone" {
  command = plan

  assert {
    condition     = google_container_node_pool.runsc_candidate["v1"].autoscaling[0].total_max_node_count == 1
    error_message = "max_node_count must cap the candidate pool across all zones"
  }

  assert {
    condition     = google_container_node_pool.runsc_candidate["v1"].autoscaling[0].max_node_count == null
    error_message = "a per-zone max multiplies the candidate cap by the zone count"
  }
}
