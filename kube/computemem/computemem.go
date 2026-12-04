// Package computemem is an in-memory cluster.ComputeClient.
package computemem

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/majorcontext/dungeon/kube/cluster"
)

// Client keeps snapshots and zonal disks in memory.
type Client struct {
	mu    sync.Mutex
	snaps map[string]cluster.ComputeSnapshot
	disks map[string]cluster.ComputeDisk
	next  uint64
}

var _ cluster.ComputeClient = (*Client)(nil)

// New returns an empty Client.
func New() *Client {
	return &Client{snaps: map[string]cluster.ComputeSnapshot{}, disks: map[string]cluster.ComputeDisk{}}
}

// SeedDisk adds a disk and returns its handle.
func (c *Client) SeedDisk(zone, name string, sizeGiB int64) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.addDisk(zone, name, "", sizeGiB)
}

func (c *Client) addDisk(zone, name, snapshot string, sizeGiB int64) string {
	c.next++
	h := c.ZoneDiskHandle(zone, name)
	c.disks[h] = cluster.ComputeDisk{ID: c.next, Name: name, Created: time.Now(), Status: "READY", SourceSnapshot: snapshot, Handle: h, Zone: zone, SizeGiB: sizeGiB}
	return h
}

func (c *Client) CSIDriver() string { return "pd.csi.storage.gke.io" }

func (c *Client) ZoneTopologyKey() string { return "topology.gke.io/zone" }

func (c *Client) ZoneDiskHandle(zone, name string) string { return "zones/" + zone + "/disks/" + name }

func (c *Client) GetSnapshot(_ context.Context, name string) (cluster.ComputeSnapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.snaps[name]
	if !ok {
		return cluster.ComputeSnapshot{}, cluster.ErrComputeNotFound
	}
	return s, nil
}

func (c *Client) ListSnapshots(_ context.Context, prefix string) ([]cluster.ComputeSnapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []cluster.ComputeSnapshot
	for n, s := range c.snaps {
		if strings.HasPrefix(n, prefix) {
			out = append(out, s)
		}
	}
	return out, nil
}

func (c *Client) InsertSnapshot(_ context.Context, name, sourceDisk, location string, labels map[string]string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.next++
	c.snaps[name] = cluster.ComputeSnapshot{ID: c.next, Name: name, Created: time.Now(), SourceDisk: sourceDisk, Status: "READY", Labels: labels, StorageLocation: location}
	return "op-" + name, nil
}

func (c *Client) WaitOperation(context.Context, string) error { return nil }

func (c *Client) DeleteSnapshot(_ context.Context, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.snaps[name]; !ok {
		return cluster.ErrComputeNotFound
	}
	delete(c.snaps, name)
	return nil
}

func (c *Client) GetDisk(_ context.Context, handle string) (cluster.ComputeDisk, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	i := strings.Index(handle, "zones/")
	if i < 0 {
		return cluster.ComputeDisk{}, cluster.ErrComputeNotFound
	}
	d, ok := c.disks[handle[i:]]
	if !ok {
		return cluster.ComputeDisk{}, cluster.ErrComputeNotFound
	}
	return d, nil
}

func (c *Client) InsertZoneDisk(_ context.Context, name string, spec cluster.ColdRestoreSpec) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.addDisk(spec.Zones[0], name, spec.Snapshot, int64(spec.SizeGiB))
	return nil
}

func (c *Client) ListZoneDisks(_ context.Context, region, prefix string) ([]cluster.ComputeDisk, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []cluster.ComputeDisk
	for _, d := range c.disks {
		if strings.HasPrefix(d.Zone, region+"-") && strings.HasPrefix(d.Name, prefix) {
			out = append(out, d)
		}
	}
	return out, nil
}

func (c *Client) DeleteZoneDisk(_ context.Context, zone, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	h := c.ZoneDiskHandle(zone, name)
	if _, ok := c.disks[h]; !ok {
		return cluster.ErrComputeNotFound
	}
	delete(c.disks, h)
	return nil
}
