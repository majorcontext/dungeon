# The keep annotation stops a Helm upgrade or rollback from pruning an object that Terraform adopted.
resource "kubernetes_role_v1" "sandbox_manager" {
  metadata {
    name      = "${var.name_prefix}-sandbox-manager"
    namespace = local.workload_namespace
    annotations = var.helm_keep_annotation ? {
      "helm.sh/resource-policy" = "keep"
    } : null
  }

  rule {
    api_groups = ["extensions.agents.x-k8s.io"]
    resources  = ["sandboxtemplates"]
    verbs      = ["create", "get", "update", "delete"]
  }

  # patch is required beyond update: warm pool replica changes are JSON Patch writes.
  rule {
    api_groups = ["extensions.agents.x-k8s.io"]
    resources  = ["sandboxwarmpools"]
    verbs      = ["create", "get", "list", "watch", "update", "patch", "delete"]
  }

  rule {
    api_groups = ["extensions.agents.x-k8s.io"]
    resources  = ["sandboxclaims"]
    verbs      = ["create", "get", "list", "watch", "delete"]
  }

  rule {
    api_groups = ["agents.x-k8s.io"]
    resources  = ["sandboxes"]
    verbs      = ["get", "list", "delete"]
  }

  rule {
    api_groups = [""]
    resources  = ["services"]
    verbs      = ["get", "list", "watch"]
  }

  rule {
    api_groups = [""]
    resources  = ["persistentvolumeclaims"]
    verbs      = ["create", "delete", "get", "list", "patch", "update"]
  }

  rule {
    api_groups = [""]
    resources  = ["configmaps"]
    verbs      = ["create", "get", "list", "delete"]
  }

  rule {
    api_groups = ["snapshot.storage.k8s.io"]
    resources  = ["volumesnapshots"]
    verbs      = ["create", "get", "list", "delete"]
  }

  # patch labels an adopted warm pool replica with its sandbox ID.
  rule {
    api_groups = [""]
    resources  = ["pods"]
    verbs      = ["get", "list", "watch", "delete", "patch"]
  }

  rule {
    api_groups = ["metrics.k8s.io"]
    resources  = ["pods"]
    verbs      = ["get"]
  }

  rule {
    api_groups = [""]
    resources  = ["pods/log"]
    verbs      = ["get"]
  }

  rule {
    api_groups = ["batch"]
    resources  = ["jobs"]
    verbs      = ["create", "get", "list", "watch", "delete"]
  }

  rule {
    api_groups = ["apps"]
    resources  = ["daemonsets"]
    verbs      = ["create", "get", "list", "update", "delete"]
  }

  dynamic "rule" {
    for_each = var.create_runsc_installer_rbac ? [
      { api_groups = [""], resources = ["pods"], verbs = ["create", "update"] },
      { api_groups = ["batch"], resources = ["jobs"], verbs = ["update"] },
      { api_groups = ["apps"], resources = ["deployments"], verbs = ["create", "get", "list", "update", "delete"] },
      { api_groups = ["networking.k8s.io"], resources = ["networkpolicies"], verbs = ["create", "get", "list", "update", "delete"] },
    ] : []
    content {
      api_groups = rule.value.api_groups
      resources  = rule.value.resources
      verbs      = rule.value.verbs
    }
  }

  rule {
    api_groups = [""]
    resources  = ["events"]
    verbs      = ["get", "list"]
  }
}

resource "kubernetes_role_binding_v1" "sandbox_manager" {
  metadata {
    name      = "${var.name_prefix}-sandbox-manager"
    namespace = local.workload_namespace
    annotations = var.helm_keep_annotation ? {
      "helm.sh/resource-policy" = "keep"
    } : null
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "Role"
    name      = kubernetes_role_v1.sandbox_manager.metadata[0].name
  }

  dynamic "subject" {
    for_each = var.driver_ksa == null ? [] : [var.driver_ksa]
    content {
      kind      = "ServiceAccount"
      name      = subject.value.name
      namespace = subject.value.namespace
    }
  }

  dynamic "subject" {
    for_each = var.driver_gcp_user == null ? [] : [var.driver_gcp_user]
    content {
      api_group = "rbac.authorization.k8s.io"
      kind      = "User"
      name      = subject.value
    }
  }
}

resource "kubernetes_role_v1" "bootconfig_secrets" {
  metadata {
    name      = "${var.name_prefix}-bootconfig-secrets"
    namespace = local.workload_namespace
  }

  rule {
    api_groups = [""]
    resources  = ["secrets"]
    verbs      = ["create", "delete", "get", "list", "update"]
  }
}

resource "kubernetes_role_binding_v1" "bootconfig_secrets" {
  metadata {
    name      = "${var.name_prefix}-bootconfig-secrets"
    namespace = local.workload_namespace
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "Role"
    name      = kubernetes_role_v1.bootconfig_secrets.metadata[0].name
  }

  dynamic "subject" {
    for_each = var.driver_ksa == null ? [] : [var.driver_ksa]
    content {
      kind      = "ServiceAccount"
      name      = subject.value.name
      namespace = subject.value.namespace
    }
  }

  dynamic "subject" {
    for_each = var.driver_gcp_user == null ? [] : [var.driver_gcp_user]
    content {
      api_group = "rbac.authorization.k8s.io"
      kind      = "User"
      name      = subject.value
    }
  }
}

resource "kubernetes_role_v1" "replace_leases" {
  metadata {
    name      = "${var.name_prefix}-replace-leases"
    namespace = local.workload_namespace
  }

  rule {
    api_groups = ["coordination.k8s.io"]
    resources  = ["leases"]
    verbs      = ["create", "delete", "get", "list", "update"]
  }
}

resource "kubernetes_role_binding_v1" "replace_leases" {
  metadata {
    name      = "${var.name_prefix}-replace-leases"
    namespace = local.workload_namespace
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "Role"
    name      = kubernetes_role_v1.replace_leases.metadata[0].name
  }

  dynamic "subject" {
    for_each = var.driver_ksa == null ? [] : [var.driver_ksa]
    content {
      kind      = "ServiceAccount"
      name      = subject.value.name
      namespace = subject.value.namespace
    }
  }

  dynamic "subject" {
    for_each = var.driver_gcp_user == null ? [] : [var.driver_gcp_user]
    content {
      api_group = "rbac.authorization.k8s.io"
      kind      = "User"
      name      = subject.value
    }
  }
}

resource "kubernetes_role_v1" "gatekeeper_manager" {
  metadata {
    name      = "${var.name_prefix}-gatekeeper-manager"
    namespace = var.companion_namespace
  }

  rule {
    api_groups = ["apps"]
    resources  = ["deployments"]
    verbs      = ["create", "list", "patch", "delete"]
  }

  rule {
    api_groups = [""]
    resources  = ["services"]
    verbs      = ["create", "get", "patch", "delete"]
  }

  rule {
    api_groups = [""]
    resources  = ["secrets"]
    verbs      = ["create", "get", "patch", "delete"]
  }

  rule {
    api_groups     = [""]
    resources      = ["configmaps"]
    verbs          = ["get"]
    resource_names = var.companion_resource_names
  }

  rule {
    api_groups = ["policy"]
    resources  = ["poddisruptionbudgets"]
    verbs      = ["create", "get", "patch", "delete"]
  }

  rule {
    api_groups = ["networking.k8s.io"]
    resources  = ["networkpolicies"]
    verbs      = ["create", "delete"]
  }
}

resource "kubernetes_role_binding_v1" "gatekeeper_manager" {
  metadata {
    name      = "${var.name_prefix}-gatekeeper-manager"
    namespace = var.companion_namespace
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "Role"
    name      = kubernetes_role_v1.gatekeeper_manager.metadata[0].name
  }

  dynamic "subject" {
    for_each = var.driver_ksa == null ? [] : [var.driver_ksa]
    content {
      kind      = "ServiceAccount"
      name      = subject.value.name
      namespace = subject.value.namespace
    }
  }

  dynamic "subject" {
    for_each = var.driver_gcp_user == null ? [] : [var.driver_gcp_user]
    content {
      api_group = "rbac.authorization.k8s.io"
      kind      = "User"
      name      = subject.value
    }
  }
}

resource "kubernetes_cluster_role_v1" "stuck_attachment_reaper" {
  metadata {
    name = "${var.name_prefix}-stuck-attachment-reaper"
  }

  rule {
    api_groups = ["storage.k8s.io"]
    resources  = ["volumeattachments"]
    verbs      = ["list"]
  }

  rule {
    api_groups = ["storage.k8s.io"]
    resources  = ["storageclasses"]
    verbs      = ["get"]
  }

  rule {
    api_groups = ["node.k8s.io"]
    resources  = ["runtimeclasses"]
    verbs      = ["get"]
  }

  rule {
    api_groups = ["snapshot.storage.k8s.io"]
    resources  = ["volumesnapshotclasses"]
    verbs      = ["get"]
  }

  rule {
    api_groups = [""]
    resources  = ["persistentvolumes"]
    verbs      = ["get"]
  }

  rule {
    api_groups = [""]
    resources  = ["nodes"]
    verbs      = ["get"]
  }
}

resource "kubernetes_cluster_role_binding_v1" "stuck_attachment_reaper" {
  metadata {
    name = "${var.name_prefix}-stuck-attachment-reaper"
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "ClusterRole"
    name      = kubernetes_cluster_role_v1.stuck_attachment_reaper.metadata[0].name
  }

  dynamic "subject" {
    for_each = var.driver_ksa == null ? [] : [var.driver_ksa]
    content {
      kind      = "ServiceAccount"
      name      = subject.value.name
      namespace = subject.value.namespace
    }
  }

  dynamic "subject" {
    for_each = var.driver_gcp_user == null ? [] : [var.driver_gcp_user]
    content {
      api_group = "rbac.authorization.k8s.io"
      kind      = "User"
      name      = subject.value
    }
  }
}

resource "kubernetes_role_v1" "node_lease_reader" {
  metadata {
    name      = "${var.name_prefix}-node-lease-reader"
    namespace = "kube-node-lease"
  }

  rule {
    api_groups = ["coordination.k8s.io"]
    resources  = ["leases"]
    verbs      = ["get"]
  }
}

resource "kubernetes_role_binding_v1" "node_lease_reader" {
  metadata {
    name      = "${var.name_prefix}-node-lease-reader"
    namespace = "kube-node-lease"
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "Role"
    name      = kubernetes_role_v1.node_lease_reader.metadata[0].name
  }

  dynamic "subject" {
    for_each = var.driver_ksa == null ? [] : [var.driver_ksa]
    content {
      kind      = "ServiceAccount"
      name      = subject.value.name
      namespace = subject.value.namespace
    }
  }

  dynamic "subject" {
    for_each = var.driver_gcp_user == null ? [] : [var.driver_gcp_user]
    content {
      api_group = "rbac.authorization.k8s.io"
      kind      = "User"
      name      = subject.value
    }
  }
}

resource "kubernetes_cluster_role_v1" "disk_pool_pv_manager" {
  metadata {
    name = "${var.name_prefix}-disk-pool-pv-manager"
  }

  rule {
    api_groups = [""]
    resources  = ["persistentvolumes"]
    verbs      = ["get", "list", "create", "update", "patch", "delete"]
  }
}

resource "kubernetes_cluster_role_binding_v1" "disk_pool_pv_manager" {
  metadata {
    name = "${var.name_prefix}-disk-pool-pv-manager"
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "ClusterRole"
    name      = kubernetes_cluster_role_v1.disk_pool_pv_manager.metadata[0].name
  }

  dynamic "subject" {
    for_each = var.driver_ksa == null ? [] : [var.driver_ksa]
    content {
      kind      = "ServiceAccount"
      name      = subject.value.name
      namespace = subject.value.namespace
    }
  }

  dynamic "subject" {
    for_each = var.driver_gcp_user == null ? [] : [var.driver_gcp_user]
    content {
      api_group = "rbac.authorization.k8s.io"
      kind      = "User"
      name      = subject.value
    }
  }
}

resource "kubernetes_cluster_role_v1" "node_join_watcher" {
  metadata {
    name = "${var.name_prefix}-node-join-watcher"
  }

  rule {
    api_groups = [""]
    resources  = ["nodes"]
    verbs      = ["list", "watch"]
  }
}

resource "kubernetes_cluster_role_binding_v1" "node_join_watcher" {
  metadata {
    name = "${var.name_prefix}-node-join-watcher"
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "ClusterRole"
    name      = kubernetes_cluster_role_v1.node_join_watcher.metadata[0].name
  }

  dynamic "subject" {
    for_each = var.driver_ksa == null ? [] : [var.driver_ksa]
    content {
      kind      = "ServiceAccount"
      name      = subject.value.name
      namespace = subject.value.namespace
    }
  }

  dynamic "subject" {
    for_each = var.driver_gcp_user == null ? [] : [var.driver_gcp_user]
    content {
      api_group = "rbac.authorization.k8s.io"
      kind      = "User"
      name      = subject.value
    }
  }
}

resource "kubernetes_cluster_role_v1" "crd_reader" {
  metadata {
    name = "${var.name_prefix}-crd-reader"
  }

  rule {
    api_groups     = ["apiextensions.k8s.io"]
    resources      = ["customresourcedefinitions"]
    resource_names = ["sandboxes.agents.x-k8s.io", "sandboxclaims.extensions.agents.x-k8s.io", "sandboxtemplates.extensions.agents.x-k8s.io", "sandboxwarmpools.extensions.agents.x-k8s.io"]
    verbs          = ["get"]
  }
}

resource "kubernetes_cluster_role_binding_v1" "crd_reader" {
  metadata {
    name = "${var.name_prefix}-crd-reader"
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "ClusterRole"
    name      = kubernetes_cluster_role_v1.crd_reader.metadata[0].name
  }

  dynamic "subject" {
    for_each = var.driver_ksa == null ? [] : [var.driver_ksa]
    content {
      kind      = "ServiceAccount"
      name      = subject.value.name
      namespace = subject.value.namespace
    }
  }

  dynamic "subject" {
    for_each = var.driver_gcp_user == null ? [] : [var.driver_gcp_user]
    content {
      api_group = "rbac.authorization.k8s.io"
      kind      = "User"
      name      = subject.value
    }
  }
}

resource "kubernetes_role_v1" "service_reader" {
  count = var.create_service_reader_role ? 1 : 0

  metadata {
    name      = "${var.name_prefix}-service-reader"
    namespace = var.companion_namespace
  }

  rule {
    api_groups = [""]
    resources  = ["services"]
    verbs      = ["get", "list", "watch"]
  }
}

resource "kubernetes_role_binding_v1" "service_reader" {
  count = var.create_service_reader_role ? 1 : 0

  metadata {
    name      = "${var.name_prefix}-service-reader"
    namespace = var.companion_namespace
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "Role"
    name      = kubernetes_role_v1.service_reader[0].metadata[0].name
  }

  dynamic "subject" {
    for_each = var.driver_ksa == null ? [] : [var.driver_ksa]
    content {
      kind      = "ServiceAccount"
      name      = subject.value.name
      namespace = subject.value.namespace
    }
  }

  dynamic "subject" {
    for_each = var.driver_gcp_user == null ? [] : [var.driver_gcp_user]
    content {
      api_group = "rbac.authorization.k8s.io"
      kind      = "User"
      name      = subject.value
    }
  }
}
