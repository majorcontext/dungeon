package gcp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/api/option"

	"github.com/majorcontext/dungeon/kube/cluster"
)

func TestGoogleCompute_RequestsAndNormalisedResponses(t *testing.T) {
	var inserted map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /projects/p/global/snapshots":
			_ = json.NewDecoder(r.Body).Decode(&inserted)
			_, _ = w.Write([]byte(`{"name":"op"}`))
		case "GET /projects/p/global/snapshots/cold-a":
			_, _ = w.Write([]byte(`{"name":"cold-a","status":"READY","storageBytes":"42","sourceDisk":"https://www.googleapis.com/compute/v1/projects/p/zones/z/disks/d"}`))
		case "GET /projects/p/global/snapshots":
			if r.URL.Query().Get("filter") != `name eq "cold-.*"` {
				t.Errorf("filter = %q", r.URL.Query().Get("filter"))
			}
			if r.URL.Query().Get("pageToken") == "" {
				_, _ = w.Write([]byte(`{"items":[{"name":"cold-a","creationTimestamp":"2026-09-01T00:00:00Z"}],"nextPageToken":"n"}`))
			} else {
				_, _ = w.Write([]byte(`{"items":[{"name":"cold-c","id":"9"}]}`))
			}
		case "POST /projects/p/global/operations/op/wait":
			_, _ = w.Write([]byte(`{"name":"op","status":"DONE","error":{"errors":[{"code":"INVALID_USAGE","message":"Disk attachment changed while trying to make a snapshot."}]}}`))
		case "GET /projects/p/zones/z/disks/d":
			_, _ = w.Write([]byte(`{"id":"18446744073709551615"}`))
		default:
			http.Error(w, `{"error":{"code":404,"message":"nope"}}`, http.StatusNotFound)
		}
	}))
	defer srv.Close()
	g, err := NewCompute(context.Background(), "p", option.WithEndpoint(srv.URL), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	op, err := g.InsertSnapshot(context.Background(), "cold-a", "projects/p/zones/z/disks/d", "", nil)
	if err != nil || op != "op" {
		t.Fatalf("insert = %q, %v; want operation op", op, err)
	}
	if err := g.WaitOperation(context.Background(), op); !errors.Is(err, cluster.ErrComputeOperationFailed) || !strings.Contains(err.Error(), "INVALID_USAGE: Disk attachment changed") {
		t.Errorf("operation error = %v, want cluster.ErrComputeOperationFailed with its code and message", err)
	}
	if inserted["name"] != "cold-a" || inserted["sourceDisk"] != "projects/p/zones/z/disks/d" {
		t.Errorf("insert body = %v", inserted)
	}
	got, err := g.GetSnapshot(context.Background(), "cold-a")
	if err != nil || got.StorageBytes != 42 || got.SourceDisk != "projects/p/zones/z/disks/d" {
		t.Errorf("snapshot = %+v, %v; want bytes 42 and a project-relative source", got, err)
	}
	list, err := g.ListSnapshots(context.Background(), "cold-")
	if err != nil || len(list) != 2 || list[0].Name != "cold-a" || !list[0].Created.Equal(time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)) || list[1].ID != 9 {
		t.Errorf("list = %+v, %v; want both pages", list, err)
	}
	if d, err := g.GetDisk(context.Background(), "projects/p/zones/z/disks/d"); err != nil || d.ID != 1<<64-1 {
		t.Errorf("zonal disk = %+v, %v", d, err)
	}
	if _, err := g.GetSnapshot(context.Background(), "cold-b"); !errors.Is(err, cluster.ErrComputeNotFound) {
		t.Errorf("absent snapshot error = %v, want cluster.ErrComputeNotFound", err)
	}
}

func TestGoogleCompute_ZonalDiskRequests(t *testing.T) {
	var body map[string]any
	var deleted bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /projects/p/zones/r-a/disks":
			_ = json.NewDecoder(r.Body).Decode(&body)
		case "GET /projects/p/aggregated/disks":
			_, _ = w.Write([]byte(`{"items":{"zones/r-a":{"disks":[{"name":"cold-z","zone":"https://x/projects/p/zones/r-a","selfLink":"https://x/projects/p/zones/r-a/disks/cold-z"}]},"zones/q-b":{"disks":[{"name":"cold-q"}]},"regions/r":{"disks":[{"name":"cold-d"}]}}}`))
			return
		case "GET /projects/p/zones/r-a/disks/cold-z":
			_, _ = w.Write([]byte(`{"name":"cold-z","lastAttachTimestamp":"garbage"}`))
			return
		case "DELETE /projects/p/zones/r-a/disks/cold-z":
			deleted = true
		default:
			http.Error(w, `{"error":{"code":404,"message":"nope"}}`, http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(`{"name":"op"}`))
	}))
	defer srv.Close()
	g, err := NewCompute(context.Background(), "p", option.WithEndpoint(srv.URL), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := g.InsertZoneDisk(ctx, "cold-z", cluster.ColdRestoreSpec{Region: "r", Snapshot: "cold-a", DiskType: "hd", SizeGiB: 20, Zones: []string{"r-a"}}); err != nil {
		t.Fatal(err)
	}
	if body["sourceSnapshot"] != "projects/p/global/snapshots/cold-a" || body["type"] != "projects/p/zones/r-a/diskTypes/hd" || body["sizeGb"] != "20" || body["replicaZones"] != nil {
		t.Errorf("zonal disk body = %v", body)
	}
	got, err := g.ListZoneDisks(ctx, "r", "cold-")
	if len(got) != 1 || got[0].Name != "cold-z" || got[0].Zone != "r-a" || got[0].Handle != "projects/p/zones/r-a/disks/cold-z" {
		t.Errorf("zonal disks = %+v, %v; want only the zonal disk of region r", got, err)
	}
	if d, err := g.GetDisk(ctx, "zones/r-a/disks/cold-z"); err != nil || d.LastAttach.IsZero() {
		t.Errorf("an unparsable lastAttachTimestamp read %+v, %v; want a non-zero LastAttach", d, err)
	}
	if err := g.DeleteZoneDisk(ctx, "r-a", "cold-z"); err != nil || !deleted {
		t.Errorf("delete zonal disk = %v, deleted %v", err, deleted)
	}
	if err := g.DeleteZoneDisk(ctx, "r-a", "cold-gone"); !errors.Is(err, cluster.ErrComputeNotFound) {
		t.Errorf("absent disk delete error = %v, want cluster.ErrComputeNotFound", err)
	}
}
