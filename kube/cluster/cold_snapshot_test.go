package cluster

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/majorcontext/dungeon/sandbox"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestSnapshotBoxDisk_WaitsOnTheInsertOperation(t *testing.T) {
	attachmentChanged := fmt.Errorf("%w: INVALID_USAGE: Disk attachment changed while trying to make a snapshot.", ErrComputeOperationFailed)
	for _, tc := range []struct {
		name    string
		opErr   error
		status  func(time.Duration) string
		wantErr error
	}{
		{
			name: "snapshot appears when its operation completes",
			status: func(d time.Duration) string {
				if d < 3*time.Second {
					return ""
				}
				return "READY"
			},
		},
		{
			name:  "operation fails and compute rolls back its snapshot",
			opErr: attachmentChanged,
			status: func(d time.Duration) string {
				switch {
				case d < 8*time.Second:
					return "CREATING"
				case d < 10*time.Second:
					return "DELETING"
				}
				return ""
			},
			wantErr: ErrComputeOperationFailed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fc := newFakeCompute()
				fc.snapStatusAt, fc.opAfter, fc.opErr = tc.status, 11*time.Second, tc.opErr
				c, _ := coldFixture(t, fc)
				ref, _, err := c.SnapshotBoxDiskFenced(context.Background(), coldBox, "bx", "live", "", sandbox.Fence{Token: "tok"}, time.Minute)
				if !errors.Is(err, tc.wantErr) || errors.Is(err, ErrComputeNotFound) {
					t.Fatalf("error = %v, want %v", err, tc.wantErr)
				}
				if tc.wantErr == nil && ref != tokSnapName(t, "tok") {
					t.Errorf("ref = %q, want %q", ref, tokSnapName(t, "tok"))
				}
			})
		})
	}
}

func TestSnapshotBoxDisk_DeletingSnapshotIsTerminal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fc := newFakeCompute()
		c, _ := coldFixture(t, fc)
		fc.snaps[tokSnapName(t, "tok")] = ComputeSnapshot{Name: tokSnapName(t, "tok"), SourceDisk: coldSourceDisk, Status: "DELETING"}
		start := time.Now()
		_, _, err := c.SnapshotBoxDiskFenced(context.Background(), coldBox, "bx", "live", "", sandbox.Fence{Token: "tok"}, time.Minute)
		if err == nil || errors.Is(err, ErrSnapshotNotReady) || time.Since(start) != 0 {
			t.Fatalf("error = %v after %v, want an immediate deleting error", err, time.Since(start))
		}
	})
}

func dep(t *testing.T, kube *kubefake.Clientset, boxID string) *appsv1.Deployment {
	t.Helper()
	d, err := kube.Tracker().Get(appsv1.SchemeGroupVersion.WithResource("deployments"), testDeployment().Gatekeeper.Namespace, mustCompanionName(t, boxID))
	if err != nil {
		t.Fatalf("get companion deployment: %v", err)
	}
	return d.(*appsv1.Deployment).DeepCopy()
}

func ensuredCompanion(t *testing.T, unmark bool) (*Client, *kubefake.Clientset, string, *appsv1.Deployment) {
	t.Helper()
	boxID := newBoxID()
	c, kube := newGatekeeperTestClient(t, []byte(strings.Repeat("k", 32)), gatekeeperTemplateConfigMap(t))
	if _, err := c.EnsureGatekeeper(t.Context(), boxID, neonEnv(""), sandbox.Fence{}); err != nil {
		t.Fatal(err)
	}
	d := dep(t, kube, boxID)
	if unmark {
		delete(d.Annotations, testLabels().GatekeeperDependentsOwnedAnnotation)
		_ = kube.Tracker().Update(appsv1.SchemeGroupVersion.WithResource("deployments"), d, testDeployment().Gatekeeper.Namespace)
	}
	return c, kube, boxID, d
}

func TestEnsureGatekeeper_DeploymentDeletedDuringTheRaiseFailsRetryably(t *testing.T) {
	c, kube, boxID, _ := ensuredCompanion(t, false)
	lists := 0
	kube.PrependReactor("list", "deployments", func(ktesting.Action) (bool, runtime.Object, error) {
		lists++
		return lists == 1, &appsv1.DeploymentList{}, nil
	})
	if _, err := c.EnsureGatekeeper(t.Context(), boxID, neonEnv(""), sandbox.Fence{Epoch: 4, Token: "t4"}); err == nil {
		t.Fatal("an ensure whose deployment vanished before its fence was raised succeeded")
	}
}

func TestEnsureGatekeeper_APartlyCreatedCompanionIsMarkedOwned(t *testing.T) {
	boxID := newBoxID()
	c, kube := newGatekeeperTestClient(t, []byte(strings.Repeat("k", 32)), gatekeeperTemplateConfigMap(t))
	kube.PrependReactor("create", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("create failed")
	})
	if _, err := c.EnsureGatekeeper(t.Context(), boxID, neonEnv(""), sandbox.Fence{}); err == nil {
		t.Fatal("ensure succeeded without its secret")
	}
	if dep(t, kube, boxID).Annotations[testLabels().GatekeeperDependentsOwnedAnnotation] != "true" {
		t.Fatal("a partly created companion is not marked owned, so a late by-name delete could remove a newer claim's dependents")
	}
}
