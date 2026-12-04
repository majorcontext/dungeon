package cluster

import (
	"strings"
)

func (s GoldenPoolSpec) AgentSecret() string { return s.poolAgentSecret }

// GoldenPoolOfTemplate is the inverse of GoldenPoolTemplateName.
func GoldenPoolOfTemplate(template string) string { return strings.TrimSuffix(template, "-template") }
