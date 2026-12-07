output "cluster_name" {
  description = "GKE Standard cluster name."
  value       = google_container_cluster.this.name
}

output "cluster_location" {
  description = "GKE cluster location (region)."
  value       = google_container_cluster.this.location
}

output "cluster_endpoint" {
  description = "Kubernetes API server endpoint (host:port)."
  value       = google_container_cluster.this.endpoint
}

output "cluster_dns_endpoint" {
  description = "DNS-based Kubernetes API endpoint. IAM authorizes each call, and it serves a publicly trusted certificate."
  value       = google_container_cluster.this.control_plane_endpoints_config[0].dns_endpoint_config[0].endpoint
}

output "cluster_ca_certificate" {
  description = "Base64-encoded cluster CA certificate for the Kubernetes API server."
  value       = google_container_cluster.this.master_auth[0].cluster_ca_certificate
  sensitive   = true
}

output "subnet_name" {
  description = "Subnetwork name for this region."
  value       = google_compute_subnetwork.this.name
}

output "subnet_primary_cidr" {
  description = "Primary (node) IP range for this region's subnet."
  value       = google_compute_subnetwork.this.ip_cidr_range
}

output "subnet_pod_cidr" {
  description = "Pod secondary IP range for this region's subnet."
  value       = google_compute_subnetwork.this.secondary_ip_range[0].ip_cidr_range
}

output "subnet_service_cidr" {
  description = "Service secondary IP range for this region's subnet."
  value       = google_compute_subnetwork.this.secondary_ip_range[1].ip_cidr_range
}

output "node_egress_policy_enforced" {
  description = "Whether the dataplane applies egress NetworkPolicy to the pod's own node and to host-network destinations (Dataplane V2). Pass it to the sandbox client as NodeEgressPolicyEnforced."
  value       = google_container_cluster.this.datapath_provider == "ADVANCED_DATAPATH"
}
