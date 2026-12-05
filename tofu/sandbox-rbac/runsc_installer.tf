resource "kubernetes_service_account_v1" "runsc_installer" {
  count = var.create_runsc_installer_rbac ? 1 : 0

  metadata {
    name      = "runsc-installer-runsc-installer"
    namespace = "kube-system"
  }
}

resource "kubernetes_cluster_role_v1" "runsc_installer" {
  count = var.create_runsc_installer_rbac ? 1 : 0

  metadata {
    name = "runsc-installer-runsc-installer"
  }

  rule {
    api_groups = [""]
    resources  = ["nodes"]
    verbs      = ["get", "patch"]
  }
}

resource "kubernetes_cluster_role_binding_v1" "runsc_installer" {
  count = var.create_runsc_installer_rbac ? 1 : 0

  metadata {
    name = "runsc-installer-runsc-installer"
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "ClusterRole"
    name      = kubernetes_cluster_role_v1.runsc_installer[0].metadata[0].name
  }

  subject {
    kind      = "ServiceAccount"
    name      = kubernetes_service_account_v1.runsc_installer[0].metadata[0].name
    namespace = "kube-system"
  }
}
