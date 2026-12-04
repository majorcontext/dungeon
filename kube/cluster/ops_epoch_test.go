package cluster

import (
	"errors"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"

	"github.com/majorcontext/dungeon/sandbox"
)

// TestClassifyOwner_ClaimEpochCounters pins the counter order. A nanosecond
// label an older binary wrote reads as no epoch, so its objects stay repavable.
func TestClassifyOwner_ClaimEpochCounters(t *testing.T) {
	const nanos = 1_700_000_000_000_000_000
	id := func(token string, epoch int64) claimIdentity {
		return testLabels().labelIdentity(epochLabels(token, epoch))
	}
	cases := []struct {
		name      string
		obj, mine claimIdentity
		want      sandbox.Ownership
	}{
		{"lower counter is earlier despite a later token", id(laterToken, 3), id(myToken, 5), sandbox.OwnedEarlier},
		{"higher counter is later despite an earlier token", id(earlierToken, 6), id(myToken, 5), sandbox.OwnedLater},
		{"equal counters are later", id(earlierToken, 5), id(myToken, 5), sandbox.OwnedLater},
		{"nanosecond survivor against a counter is earlier", id(laterToken, nanos), id(myToken, 1), sandbox.OwnedEarlier},
		{"just under the nanosecond floor is a counter", id(earlierToken, nanosEpochFloor-1), id(myToken, 5), sandbox.OwnedLater},
		{"counter survivor against no epoch is later", id(earlierToken, 1), id(myToken, 0), sandbox.OwnedLater},
		{"nanosecond survivor against none, token order earlier", id(earlierToken, nanos), id(myToken, 0), sandbox.OwnedEarlier},
		{"no epoch on either, token order decides", id(earlierToken, 0), id(myToken, 0), sandbox.OwnedEarlier},
		{"same token wins over any epoch", id(myToken, 9), id(myToken, 1), sandbox.OwnedSelf},
		{"no token on the survivor", id("", 9), id(myToken, 1), sandbox.OwnedEarlier},
		{"no token of my own", id(earlierToken, 1), id("", 9), sandbox.OwnedUnprovable},
	}
	for _, tc := range cases {
		if got := classifyOwner(tc.obj, tc.mine, sandbox.ForCreate); got != tc.want {
			t.Errorf("%s: classifyOwner(%+v, %+v) = %v, want %v", tc.name, tc.obj, tc.mine, got, tc.want)
		}
	}
}

func TestGatekeeperCompanion_Fence(t *testing.T) {
	key := []byte(strings.Repeat("k", 32))
	claim := func(epoch uint64, token string) sandbox.Fence { return sandbox.Fence{Epoch: epoch, Token: token} }
	tests := []struct {
		name      string
		ensure    []sandbox.Fence
		wantErr   error
		wantStamp sandbox.Fence
	}{
		{"stamps the creating claim", []sandbox.Fence{claim(3, "t3")}, nil, claim(3, "t3")},
		{"raises a lower stamp", []sandbox.Fence{claim(2, "t2"), claim(4, "t4")}, nil, claim(4, "t4")},
		{"keeps the stamp of a later claim", []sandbox.Fence{claim(4, "t4"), claim(2, "t2")}, sandbox.ErrFenced, claim(4, "t4")},
		{"stamps nothing for a call without a claim", []sandbox.Fence{{}}, nil, sandbox.Fence{}},
	}
	for _, tt := range tests {
		t.Run("ensure "+tt.name, func(t *testing.T) {
			boxID := newBoxID()
			c, kube := newGatekeeperTestClient(t, key, gatekeeperTemplateConfigMap(t))
			var err error
			for _, f := range tt.ensure {
				_, err = c.EnsureGatekeeper(t.Context(), boxID, neonEnv(""), f)
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("EnsureGatekeeper err = %v, want %v", err, tt.wantErr)
			}
			if got := testLabels().labelFence(dep(t, kube, boxID)); got != tt.wantStamp {
				t.Fatalf("companion stamp = %+v, want %+v", got, tt.wantStamp)
			}
		})
	}
	for _, tt := range []struct {
		name     string
		stamp    sandbox.Fence
		by       sandbox.Fence
		conflict bool
		wantErr  error
	}{
		{"a stale operator cannot delete a later claim's companion", claim(3, "t3"), sandbox.OperatorFence(2), false, sandbox.ErrFenced},
		{"an operator at the stamped epoch deletes", claim(3, "t3"), sandbox.OperatorFence(3), false, nil},
		{"an unstamped legacy companion is deleted", sandbox.Fence{}, sandbox.OperatorFence(1), false, nil},
		{"a changed deployment is fenced", claim(3, "t3"), sandbox.OperatorFence(3), true, sandbox.ErrFenced},
	} {
		t.Run("delete "+tt.name, func(t *testing.T) {
			boxID := newBoxID()
			c, kube := newGatekeeperTestClient(t, key, gatekeeperTemplateConfigMap(t))
			if _, err := c.EnsureGatekeeper(t.Context(), boxID, neonEnv(""), tt.stamp); err != nil {
				t.Fatalf("EnsureGatekeeper: %v", err)
			}
			if tt.conflict {
				seed := dep(t, kube, boxID)
				seed.UID, seed.ResourceVersion = "u1", "7"
				_ = kube.Tracker().Update(appsv1.SchemeGroupVersion.WithResource("deployments"), seed, testDeployment().Gatekeeper.Namespace)
				kube.PrependReactor("delete", "deployments", func(a ktesting.Action) (bool, runtime.Object, error) {
					if pre := a.(ktesting.DeleteAction).GetDeleteOptions().Preconditions; pre == nil || *pre.UID != "u1" || *pre.ResourceVersion != "7" {
						t.Errorf("delete preconditions = %+v, want UID u1 and resourceVersion 7", pre)
					}
					later := dep(t, kube, boxID)
					later.UID = "u2"
					_ = kube.Tracker().Update(appsv1.SchemeGroupVersion.WithResource("deployments"), later, testDeployment().Gatekeeper.Namespace)
					return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "deployments"}, "d", errors.New("changed"))
				})
			}
			err := c.DeleteGatekeeper(t.Context(), boxID, tt.by)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("DeleteGatekeeper err = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr == nil {
				assertGatekeeperGone(t, kube, boxID)
				return
			}
			for _, a := range kube.Actions() {
				if a.GetVerb() == "delete" && a.GetResource().Resource != "deployments" {
					t.Fatalf("a fenced delete removed %s", a.GetResource().Resource)
				}
			}
		})
	}
}

func TestGatekeeperCompanion_DependentsFollowTheDeployment(t *testing.T) {
	c, kube, boxID, first := ensuredCompanion(t, false)
	name := mustCompanionName(t, boxID)
	ownerOf := func() types.UID {
		sec, _ := kube.CoreV1().Secrets(testDeployment().Gatekeeper.Namespace).Get(t.Context(), name, metav1.GetOptions{})
		return sec.OwnerReferences[0].UID
	}
	if ownerOf() != first.UID || first.Annotations[testLabels().GatekeeperDependentsOwnedAnnotation] != "true" {
		t.Fatalf("dependents are not owned by the deployment %q: %v", first.UID, first.Annotations)
	}
	if err := c.DeleteGatekeeper(t.Context(), boxID, sandbox.OperatorFence(3)); err != nil {
		t.Fatal(err)
	}
	for _, a := range kube.Actions() {
		d, ok := a.(ktesting.DeleteAction)
		if ok && d.GetResource().Resource != "deployments" && d.GetResource().Resource != "networkpolicies" {
			t.Fatalf("a delete removed %s by name", d.GetResource().Resource)
		}
		if ok && d.GetResource().Resource == "deployments" && *d.GetDeleteOptions().PropagationPolicy != metav1.DeletePropagationBackground {
			t.Fatalf("propagation = %v, want background", *d.GetDeleteOptions().PropagationPolicy)
		}
	}
	_ = kube.CoreV1().Secrets(testDeployment().Gatekeeper.Namespace).Delete(t.Context(), name, metav1.DeleteOptions{})
	_ = kube.CoreV1().Services(testDeployment().Gatekeeper.Namespace).Delete(t.Context(), name, metav1.DeleteOptions{})
	_ = kube.PolicyV1().PodDisruptionBudgets(testDeployment().Gatekeeper.Namespace).Delete(t.Context(), name, metav1.DeleteOptions{})
	if _, err := c.EnsureGatekeeper(t.Context(), boxID, neonEnv(""), sandbox.Fence{Epoch: 4, Token: "t4"}); err != nil {
		t.Fatal(err)
	}
	if second := dep(t, kube, boxID); second.UID == first.UID || ownerOf() != second.UID {
		t.Fatalf("a newer ensure left the dependents owned by %q, want %q", ownerOf(), second.UID)
	}
}

func TestGatekeeperCompanion_LegacyDependents(t *testing.T) {
	c, kube, boxID, _ := ensuredCompanion(t, true)
	if err := c.DeleteGatekeeper(t.Context(), boxID, sandbox.OperatorFence(1)); err != nil {
		t.Fatal(err)
	}
	if _, err := kube.CoreV1().Secrets(testDeployment().Gatekeeper.Namespace).Get(t.Context(), mustCompanionName(t, boxID), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a legacy companion's secret survived its delete: %v", err)
	}
}

func TestDeleteGatekeeper_WithoutDeploymentDeletesNothing(t *testing.T) {
	boxID := newBoxID()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: mustCompanionName(t, boxID), Namespace: testDeployment().Gatekeeper.Namespace}}
	c, kube := newGatekeeperTestClient(t, []byte(strings.Repeat("k", 32)), secret)
	if err := c.DeleteGatekeeper(t.Context(), boxID, sandbox.OperatorFence(1)); err != nil {
		t.Fatalf("DeleteGatekeeper: %v", err)
	}
	if _, err := kube.CoreV1().Secrets(testDeployment().Gatekeeper.Namespace).Get(t.Context(), secret.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("a delete that saw no deployment removed the secret: %v", err)
	}
}

func TestEnsureGatekeeper_StaleEnsureGetsNoIPFromALaterClaim(t *testing.T) {
	c, kube, boxID, d := ensuredCompanion(t, false)
	lists := 0
	kube.PrependReactor("list", "deployments", func(ktesting.Action) (bool, runtime.Object, error) {
		if lists++; lists == 2 {
			d.UID, d.Labels[testLabels().ClaimEpochLabel], d.Labels[testLabels().SpawnTokenLabel] = "d2", "4", "t4"
			_ = kube.Tracker().Update(appsv1.SchemeGroupVersion.WithResource("deployments"), d, testDeployment().Gatekeeper.Namespace)
		}
		return false, nil, nil
	})
	if ip, err := c.EnsureGatekeeper(t.Context(), boxID, neonEnv(""), sandbox.Fence{Epoch: 2, Token: "t2"}); !errors.Is(err, sandbox.ErrFenced) || ip != "" {
		t.Fatalf("stale ensure = %q, %v, want no IP and ErrFenced", ip, err)
	}
}
