variable "project_id" {
  description = "GCP project hosting the sandbox runtime platform."
  type        = string
}

variable "expected_project_id" {
  description = "Project ID of the deployment environment."
  type        = string
}

variable "network_id" {
  description = "ID of the shared VPC this region's subnet lives in."
  type        = string
}

variable "region" {
  description = "GCP region for the subnet and cluster."
  type        = string
}

variable "site" {
  description = "Site key used to name the node service account."
  type        = string
}

variable "subnet_name" {
  description = "Name of this region's GKE-ready VPC-native subnet."
  type        = string
}

variable "subnet_cidr" {
  description = "Primary (node) IP range for this region's subnet."
  type        = string
}

variable "pods_range_name" {
  description = "Name of the subnet's pod secondary range, reused as the cluster's ip_allocation_policy.cluster_secondary_range_name."
  type        = string
}

variable "pods_cidr" {
  description = "Pod secondary IP range for this region's subnet."
  type        = string
}

variable "services_range_name" {
  description = "Name of the subnet's Service secondary range, reused as the cluster's ip_allocation_policy.services_secondary_range_name."
  type        = string
}

variable "services_cidr" {
  description = "Service secondary IP range for this region's subnet."
  type        = string
}

variable "cluster_name" {
  description = "Name of this region's GKE Standard cluster."
  type        = string
}

variable "master_cidr" {
  description = "Private control-plane CIDR for the cluster."
  type        = string
}

variable "min_master_version" {
  description = "Minimum master version for the cluster."
  type        = string
}

variable "zones" {
  description = "Zones for the Standard node pools."
  type        = list(string)
}

variable "terraform_ci_service_account_email" {
  description = "Terraform CI service account email."
  type        = string
}

variable "runsc_candidate_pools" {
  description = "Immutable COS runsc candidate node pools keyed by version, such as v1. Empty creates none. Sandbox pods do not select a candidate. max_node_count caps the nodes of a pool across all its zones."
  type = map(object({
    cache_image_name = string
    machine_type     = optional(string, "c4a-standard-8")
    max_node_count   = optional(number, 1)
    disk_size_gb     = optional(number)
  }))
  default = {}

  validation {
    condition     = alltrue([for k in keys(var.runsc_candidate_pools) : can(regex("^v[0-9]{1,4}$", k))])
    error_message = "Each runsc_candidate_pools key must match ^v[0-9]{1,4}$."
  }

  validation {
    condition = alltrue([for c in values(var.runsc_candidate_pools) :
      can(regex("^[a-z]([-a-z0-9]{0,61}[a-z0-9])?$", c.cache_image_name)) &&
      c.max_node_count >= 0 && c.max_node_count <= 5 && floor(c.max_node_count) == c.max_node_count
    ])
    error_message = "Each candidate needs an exact image name and a whole max_node_count from 0 to 5."
  }

  validation {
    condition = alltrue([for c in values(var.runsc_candidate_pools) :
      c.disk_size_gb == null || try(c.disk_size_gb >= 100 && c.disk_size_gb <= 2000 && floor(c.disk_size_gb) == c.disk_size_gb, false)
    ])
    error_message = "A candidate disk_size_gb must be a whole number from 100 to 2000, or unset for the GKE default."
  }
}

variable "image_cache" {
  description = "Attach the production image cache as a secondary boot disk and label nodes preloaded. False for a project without the cache image."
  type        = bool
  default     = true
}

variable "label_domain" {
  description = "Domain that prefixes the node label and taint keys, such as example.com."
  type        = string
}

variable "image_cache_image_name" {
  description = "Name of the global compute image attached as the container image cache when image_cache is true."
  type        = string
}

variable "runsc_preloaded_label_value" {
  description = "Value of the runsc-preloaded node label on the cached pools when image_cache is true."
  type        = string
}

variable "node_egress_policy_verified" {
  description = "Set true only after a live check on this site showed that a pod's egress NetworkPolicy blocks its own node, the kubelet, the metadata server and every other host-network destination. The datapath alone does not prove it: NetworkPolicy may exempt traffic to the pod's own node."
  type        = bool
  default     = false
}

variable "additional_box_pools" {
  description = "Extra runsc node pools keyed by pool name, built like the standard pools. Empty adds none. compute_class labels and taints the pool for that ComputeClass; a pool belongs to one class. zones limits the pool to some of the site zones; null uses every site zone. disk_iops and disk_throughput_mibps provision the hyperdisk-balanced boot disk; set both or neither, and none keeps the Google default for the size. Set them only on a new pool: a change on an existing pool can replace its nodes."
  type = map(object({
    machine_type          = string
    disk_size_gb          = optional(number)
    disk_iops             = optional(number)
    disk_throughput_mibps = optional(number)
    max_node_count        = optional(number, 20)
    compute_class         = optional(string)
    zones                 = optional(list(string))
  }))
  default = {}

  validation {
    condition     = alltrue([for k in keys(var.additional_box_pools) : can(regex("^[a-z]([-a-z0-9]{0,38}[a-z0-9])?$", k))])
    error_message = "Each additional_box_pools key must be a lowercase pool name of at most 40 characters."
  }

  validation {
    condition = alltrue([for p in values(var.additional_box_pools) :
      can(regex("^[a-z][a-z0-9]*-[a-z]+-[0-9]+$", p.machine_type)) &&
      p.max_node_count >= 0 && floor(p.max_node_count) == p.max_node_count &&
      (p.disk_size_gb == null || try(p.disk_size_gb >= 100 && p.disk_size_gb <= 2000 && floor(p.disk_size_gb) == p.disk_size_gb, false))
    ])
    error_message = "Each additional pool needs a predefined machine type, a whole max_node_count and a disk_size_gb from 100 to 2000, or none."
  }

  validation {
    condition = alltrue([for p in values(var.additional_box_pools) :
      (p.disk_iops == null && p.disk_throughput_mibps == null) ||
      try(p.disk_iops >= 3000 && floor(p.disk_iops) == p.disk_iops && p.disk_throughput_mibps >= 140 && p.disk_throughput_mibps <= p.disk_iops / 4 && floor(p.disk_throughput_mibps) == p.disk_throughput_mibps, false)
    ])
    error_message = "disk_iops and disk_throughput_mibps go together: at least 3000 IOPS and 140 MiB/s, and at most 1 MiB/s for each 4 IOPS."
  }

  validation {
    condition = alltrue([for p in values(var.additional_box_pools) :
      p.compute_class == null || (can(regex("^[a-z]([-a-z0-9]{0,38}[a-z0-9])?$", p.compute_class)) && !can(regex("^(gke|autopilot)", p.compute_class)))
    ])
    error_message = "A compute_class must be a lowercase name that does not start with gke or autopilot."
  }
}

variable "compute_classes" {
  description = "ComputeClass manifests to output, keyed by class name. priorities is an ordered list; each item lists node pools that GKE tries together. Every pool must carry that class in compute_class. Empty outputs none."
  type = map(object({
    priorities = list(list(string))
  }))
  default = {}

  validation {
    condition = alltrue([for k, c in var.compute_classes :
      can(regex("^[a-z]([-a-z0-9]{0,38}[a-z0-9])?$", k)) && !can(regex("^(gke|autopilot)", k)) &&
      length(c.priorities) > 0 && alltrue([for p in c.priorities : length(p) > 0])
    ])
    error_message = "A class name must be lowercase and not start with gke or autopilot, and every class needs at least one non-empty priority."
  }
}
