package cluster

import "github.com/majorcontext/dungeon/sandbox"

type (
	PeerRef    = sandbox.PeerRef
	EgressPeer = sandbox.EgressPeer
	Deployment = sandbox.Deployment
)

func peerSelector(p PeerRef) map[string]interface{} {
	labels := make(map[string]interface{}, len(p.Labels))
	for k, v := range p.Labels {
		labels[k] = v
	}
	return map[string]interface{}{
		"namespaceSelector": map[string]interface{}{
			"matchLabels": map[string]interface{}{"kubernetes.io/metadata.name": p.Namespace},
		},
		"podSelector": map[string]interface{}{"matchLabels": labels},
	}
}

func egressRule(p EgressPeer) map[string]interface{} {
	ports := make([]interface{}, 0, len(p.Protocols))
	for _, proto := range p.Protocols {
		ports = append(ports, map[string]interface{}{"protocol": proto, "port": int64(p.Port)})
	}
	return map[string]interface{}{"to": []interface{}{peerSelector(p.PeerRef)}, "ports": ports}
}
