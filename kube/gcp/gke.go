package gcp

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	container "google.golang.org/api/container/v1"
	"google.golang.org/api/option"
	"k8s.io/client-go/rest"
)

const cloudPlatformScope = "https://www.googleapis.com/auth/cloud-platform"

// ClusterRestConfig reads the live endpoint (and CA, for the IP endpoint) of a GKE cluster and
// authenticates to it with an Application Default Credentials bearer token.
func ClusterRestConfig(ctx context.Context, project, location, name string) (*rest.Config, error) {
	ts, err := google.DefaultTokenSource(ctx, cloudPlatformScope)
	if err != nil {
		return nil, fmt.Errorf("oauth2/google: default token source: %w", err)
	}

	endpoint, caData, err := fetchClusterConnection(ctx, ts, fmt.Sprintf("projects/%s/locations/%s/clusters/%s", project, location, name))
	if err != nil {
		return nil, err
	}

	return &rest.Config{
		Host: "https://" + endpoint,
		TLSClientConfig: rest.TLSClientConfig{
			CAData: caData,
		},
		WrapTransport: func(rt http.RoundTripper) http.RoundTripper {
			return &oauth2.Transport{Source: ts, Base: rt}
		},
	}, nil
}

func fetchClusterConnection(ctx context.Context, ts oauth2.TokenSource, name string) (endpoint string, caData []byte, err error) {
	svc, err := container.NewService(ctx, option.WithTokenSource(ts))
	if err != nil {
		return "", nil, fmt.Errorf("container/v1: build service: %w", err)
	}

	gc, err := svc.Projects.Locations.Clusters.Get(name).Context(ctx).Do()
	if err != nil {
		return "", nil, fmt.Errorf("container/v1: get cluster %q: %w", name, err)
	}
	return clusterConnection(name, gc)
}

// clusterConnection prefers the open DNS endpoint so the IP endpoint can close; it needs no cluster CA.
func clusterConnection(name string, gc *container.Cluster) (endpoint string, caData []byte, err error) {
	if c := gc.ControlPlaneEndpointsConfig; c != nil && c.DnsEndpointConfig != nil &&
		c.DnsEndpointConfig.AllowExternalTraffic && c.DnsEndpointConfig.Endpoint != "" {
		return c.DnsEndpointConfig.Endpoint, nil, nil
	}
	if gc.Endpoint == "" {
		return "", nil, fmt.Errorf("container/v1: cluster %q has no endpoint", name)
	}
	if gc.MasterAuth == nil || gc.MasterAuth.ClusterCaCertificate == "" {
		return "", nil, fmt.Errorf("container/v1: cluster %q has no master auth CA certificate", name)
	}
	ca, err := base64.StdEncoding.DecodeString(gc.MasterAuth.ClusterCaCertificate)
	if err != nil {
		return "", nil, fmt.Errorf("container/v1: decode cluster %q CA certificate: %w", name, err)
	}
	return gc.Endpoint, ca, nil
}
