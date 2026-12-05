resource "kubernetes_namespace_v1" "workload" {
  count = var.create_workload_namespace ? 1 : 0

  metadata {
    name = var.workload_namespace
  }
}

locals {
  workload_namespace = var.create_workload_namespace ? kubernetes_namespace_v1.workload[0].metadata[0].name : var.workload_namespace
}
