variable "name_prefix" {
  description = "Prefix of every Role, ClusterRole, binding, NetworkPolicy and ServiceAccount name this module creates, joined to a fixed suffix with a dash."
  type        = string
}

variable "label_domain" {
  description = "Domain of the pod label keys that the egress NetworkPolicies select on."
  type        = string
}

variable "workload_namespace" {
  description = "Namespace of sandbox compute: where the sandbox manager Role and its sibling Roles apply."
  type        = string
}

variable "create_workload_namespace" {
  description = "Create the workload namespace with this module. False where another owner already creates it."
  type        = bool
}

variable "companion_namespace" {
  description = "Existing namespace of the companion Deployments, Services and Secrets, and of the companion ServiceAccount."
  type        = string
}

variable "companion_resource_names" {
  description = "Names of the ConfigMaps that the companion manager Role may read."
  type        = list(string)
}

variable "driver_ksa" {
  description = "ServiceAccount that runs the sandbox driver in this cluster. Null when the driver reaches the cluster as driver_gcp_user."
  type = object({
    name      = string
    namespace = string
  })
  default = null
}

variable "driver_gcp_user" {
  description = "GCP principal that the sandbox driver authenticates as when it reaches this cluster remotely. Null when the driver runs in-cluster as driver_ksa."
  type        = string
  default     = null
}

variable "gatekeeper_gcp_service_account_email" {
  description = "Email of the Google service account that the companion ServiceAccount acts as through Workload Identity."
  type        = string
}

variable "helm_keep_annotation" {
  description = "Add the helm.sh/resource-policy=keep annotation to the sandbox manager Role and RoleBinding, so a Helm release that once rendered them orphans rather than deletes them."
  type        = bool
  default     = false
}

variable "create_service_reader_role" {
  description = "Create the Role that grants Service reads in the companion namespace."
  type        = bool
  default     = false
}

variable "create_workload_egress_policies" {
  description = "Create the egress NetworkPolicies of the task Job pods and the image-prepull pods in the workload namespace."
  type        = bool
  default     = false
}

variable "create_runsc_installer_rbac" {
  description = "Create runsc installer RBAC and grant runsc backend workload permissions."
  type        = bool
  default     = false
}
