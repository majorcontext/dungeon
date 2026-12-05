resource "kubernetes_network_policy_v1" "jobs_egress" {
  count = var.create_workload_egress_policies ? 1 : 0

  metadata {
    name      = "${var.name_prefix}-jobs-egress"
    namespace = local.workload_namespace
  }

  spec {
    pod_selector {
      match_expressions {
        key      = "job-name"
        operator = "Exists"
      }
    }

    policy_types = ["Egress"]

    egress {
      to {
        ip_block {
          cidr   = "0.0.0.0/0"
          except = ["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "169.254.0.0/16"]
        }
      }
      to {
        ip_block {
          cidr   = "::/0"
          except = ["fc00::/7", "fe80::/10"]
        }
      }
    }

    egress {
      to {
        namespace_selector {
          match_labels = { "kubernetes.io/metadata.name" = "kube-system" }
        }
        pod_selector {
          match_labels = { "k8s-app" = "kube-dns" }
        }
      }
      to {
        namespace_selector {
          match_labels = { "kubernetes.io/metadata.name" = "kube-system" }
        }
        pod_selector {
          match_labels = { "k8s-app" = "node-local-dns" }
        }
      }
      to {
        ip_block {
          cidr = "169.254.20.10/32"
        }
      }
      ports {
        protocol = "UDP"
        port     = "53"
      }
      ports {
        protocol = "TCP"
        port     = "53"
      }
    }
  }
}

resource "kubernetes_network_policy_v1" "prepull_deny_egress" {
  count = var.create_workload_egress_policies ? 1 : 0

  metadata {
    name      = "${var.name_prefix}-prepull-deny-egress"
    namespace = local.workload_namespace
  }

  spec {
    pod_selector {
      match_labels = { "${var.label_domain}/prepull" = "true" }
    }

    policy_types = ["Egress"]
  }
}
