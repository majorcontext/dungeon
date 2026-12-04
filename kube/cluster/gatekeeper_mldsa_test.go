package cluster

import (
	"context"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

const (
	classicConfig = "tls: {ca_cert: ca.crt}\n"
	mldsaConfig   = "tls: {ca_cert: ca.crt, mldsa_ca_cert: ca-mldsa.crt}\n"
)

func mldsaChartConfigMap(t *testing.T) runtime.Object {
	t.Helper()
	cm := snapshotChartConfigMap(t, mldsaConfig)
	cm.Name = testDeployment().MLDSACompanionConfigMap
	return cm
}

func TestEnsureGatekeeperTemplate_ChoosesTheMLDSAConfigOnlyWhenAsked(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		template sandbox.CompanionTemplate
		withCM   bool
		want     string
	}{
		{"default template stays classic with the ML-DSA ConfigMap present", sandbox.CompanionDefault, true, classicConfig},
		{"ML-DSA template serves the ML-DSA config", sandbox.CompanionMLDSA, true, mldsaConfig},
		{"ML-DSA template falls back to classic while the chart renders none", sandbox.CompanionMLDSA, false, classicConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boxID := newBoxID()
			objs := []runtime.Object{snapshotChartConfigMap(t, classicConfig)}
			if tc.withCM {
				objs = append(objs, mldsaChartConfigMap(t))
			}
			c, kube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), objs...)
			if _, err := c.EnsureGatekeeperTemplate(ctx, boxID, tc.template, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"}); err != nil {
				t.Fatalf("EnsureGatekeeperTemplate: %v", err)
			}
			if got, _ := companionConfig(t, kube, mustCompanionName(t, boxID)); got != tc.want {
				t.Errorf("frozen config = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestEnsureGatekeeperTemplate_ARearmNeverGivesAPre3aBoxAnMLDSACompanion(t *testing.T) {
	ctx := context.Background()
	boxID := newBoxID()
	name := mustCompanionName(t, boxID)
	c, kube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), snapshotChartConfigMap(t, classicConfig), mldsaChartConfigMap(t))

	if _, err := c.EnsureGatekeeperTemplate(ctx, boxID, sandbox.CompanionDefault, neonEnv(""), sandbox.Fence{}); err != nil {
		t.Fatalf("re-arm that creates the companion: %v", err)
	}
	if got, _ := companionConfig(t, kube, name); got != classicConfig {
		t.Fatalf("a claimless ensure created a companion with config %q, want the classic one", got)
	}

	if _, err := c.EnsureGatekeeperTemplate(ctx, boxID, sandbox.CompanionMLDSA, neonEnv(""), sandbox.Fence{}); err != nil {
		t.Fatalf("claimless ensure of an existing companion: %v", err)
	}
	if got, _ := companionConfig(t, kube, name); got != classicConfig {
		t.Fatalf("a claimless ensure replaced the companion template: config %q, want the classic one", got)
	}

	if _, err := c.EnsureGatekeeperTemplate(ctx, boxID, sandbox.CompanionMLDSA, neonEnv(""), sandbox.Fence{Epoch: 2, Token: "wake"}); err != nil {
		t.Fatalf("claimed wake: %v", err)
	}
	if got, _ := companionConfig(t, kube, name); got != mldsaConfig {
		t.Fatalf("a claimed wake with the ML-DSA root left config %q, want the ML-DSA one", got)
	}
}

func TestEnsureGatekeeperTemplate_MLDSATemplateForbiddenFallsBackToClassic(t *testing.T) {
	boxID := newBoxID()
	c, kube := newGatekeeperTestClient(t, []byte("gatekeeper-hmac-key"), snapshotChartConfigMap(t, classicConfig), mldsaChartConfigMap(t))
	kube.PrependReactor("get", "configmaps", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.(ktesting.GetAction).GetName() == testDeployment().MLDSACompanionConfigMap {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, testDeployment().MLDSACompanionConfigMap, errors.New("rbac"))
		}
		return false, nil, nil
	})
	if _, err := c.EnsureGatekeeperTemplate(context.Background(), boxID, sandbox.CompanionMLDSA, neonEnv(""), sandbox.Fence{Epoch: 1, Token: "a"}); err != nil {
		t.Fatalf("EnsureGatekeeperTemplate with a forbidden ML-DSA template: %v", err)
	}
	if got, _ := companionConfig(t, kube, mustCompanionName(t, boxID)); got != classicConfig {
		t.Errorf("frozen config = %q, want the classic one", got)
	}
}
