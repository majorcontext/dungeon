package gcp

import (
	"encoding/base64"
	"testing"

	container "google.golang.org/api/container/v1"
)

// A cluster with an open DNS endpoint must be reached there with no cluster
// CA; else the control plane keeps the IP endpoint that is closing.
func TestClusterConnection(t *testing.T) {
	t.Parallel()
	ca := base64.StdEncoding.EncodeToString([]byte("ca"))
	ip := &container.Cluster{Endpoint: "34.0.0.1", MasterAuth: &container.MasterAuth{ClusterCaCertificate: ca}}
	dns := func(allow bool) *container.Cluster {
		c := *ip
		c.ControlPlaneEndpointsConfig = &container.ControlPlaneEndpointsConfig{
			DnsEndpointConfig: &container.DNSEndpointConfig{Endpoint: "gke-x.us-central1.gke.goog", AllowExternalTraffic: allow},
		}
		return &c
	}
	for _, tc := range []struct {
		name     string
		cluster  *container.Cluster
		endpoint string
		wantCA   bool
	}{
		{"dns endpoint open", dns(true), "gke-x.us-central1.gke.goog", false},
		{"dns endpoint closed to external traffic", dns(false), "34.0.0.1", true},
		{"no dns endpoint", ip, "34.0.0.1", true},
	} {
		endpoint, caData, err := clusterConnection("c", tc.cluster)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if endpoint != tc.endpoint || (caData != nil) != tc.wantCA {
			t.Errorf("%s: got %q, CA %v; want %q, CA %v", tc.name, endpoint, caData != nil, tc.endpoint, tc.wantCA)
		}
	}
}
