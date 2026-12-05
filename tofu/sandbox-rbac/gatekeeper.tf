resource "kubernetes_service_account_v1" "gatekeeper" {
  metadata {
    name      = "${var.name_prefix}-gatekeeper"
    namespace = var.companion_namespace
    annotations = {
      "iam.gke.io/gcp-service-account" = var.gatekeeper_gcp_service_account_email
    }
  }

  automount_service_account_token = false
}
