package gcp_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"

	"google.golang.org/api/option"

	"github.com/majorcontext/dungeon/kube/computetest"
	"github.com/majorcontext/dungeon/kube/gcp"
)

func TestComputeConformance(t *testing.T) {
	computetest.Run(t, func(t *testing.T) computetest.Subject {
		srv := httptest.NewServer(newComputeAPI())
		t.Cleanup(srv.Close)
		c, err := gcp.NewCompute(context.Background(), "p", option.WithEndpoint(srv.URL), option.WithoutAuthentication())
		if err != nil {
			t.Fatal(err)
		}
		return computetest.Subject{Client: c, SourceDisk: "projects/p/zones/r-a/disks/src", Region: "r", Zones: []string{"r-a"}}
	})
}

// computeAPI is a stateful stand-in for the Compute Engine snapshot and zonal disk endpoints.
type computeAPI struct {
	mu    sync.Mutex
	snaps map[string]map[string]any
	disks map[string]map[string]any
}

func newComputeAPI() *computeAPI {
	return &computeAPI{snaps: map[string]map[string]any{}, disks: map[string]map[string]any{}}
}

var filterPrefix = regexp.MustCompile(`^name eq "(.*)\.\*"$`)

func (a *computeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	p := strings.Split(strings.Trim(strings.TrimPrefix(r.URL.Path, "/projects/p/"), "/"), "/")
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	reply := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	op := map[string]any{"name": "op", "status": "DONE"}
	switch {
	case r.Method == "POST" && len(p) == 2 && p[1] == "snapshots":
		a.snaps[body["name"].(string)] = body
		body["status"] = "READY"
		reply(op)
	case r.Method == "POST" && len(p) == 4 && p[3] == "wait":
		reply(op)
	case len(p) == 3 && p[1] == "snapshots":
		s, ok := a.snaps[p[2]]
		switch {
		case !ok:
			http.Error(w, `{"error":{"code":404}}`, http.StatusNotFound)
		case r.Method == "DELETE":
			delete(a.snaps, p[2])
			reply(op)
		default:
			reply(s)
		}
	case r.Method == "GET" && len(p) == 2 && p[1] == "snapshots":
		prefix := filterPrefix.FindStringSubmatch(r.URL.Query().Get("filter"))[1]
		items := []any{}
		for n, s := range a.snaps {
			if strings.HasPrefix(n, prefix) {
				items = append(items, s)
			}
		}
		reply(map[string]any{"items": items})
	case r.Method == "POST" && len(p) == 3 && p[0] == "zones":
		zone, name := p[1], body["name"].(string)
		body["zone"] = "https://x/projects/p/zones/" + zone
		body["selfLink"] = "https://x/projects/p/zones/" + zone + "/disks/" + name
		body["status"] = "READY"
		body["sourceSnapshot"] = "https://x/" + body["sourceSnapshot"].(string)
		a.disks[zone+"/"+name] = body
		reply(op)
	case len(p) == 4 && p[0] == "zones":
		d, ok := a.disks[p[1]+"/"+p[3]]
		switch {
		case !ok:
			http.Error(w, `{"error":{"code":404}}`, http.StatusNotFound)
		case r.Method == "DELETE":
			delete(a.disks, p[1]+"/"+p[3])
			reply(op)
		default:
			reply(d)
		}
	case r.Method == "GET" && len(p) == 2 && p[0] == "aggregated":
		prefix := filterPrefix.FindStringSubmatch(r.URL.Query().Get("filter"))[1]
		items := map[string]any{}
		for k, d := range a.disks {
			if strings.HasPrefix(d["name"].(string), prefix) {
				scope := "zones/" + strings.Split(k, "/")[0]
				l, _ := items[scope].(map[string]any)
				if l == nil {
					l = map[string]any{"disks": []any{}}
					items[scope] = l
				}
				l["disks"] = append(l["disks"].([]any), d)
			}
		}
		reply(map[string]any{"items": items})
	default:
		http.Error(w, `{"error":{"code":404}}`, http.StatusNotFound)
	}
}
