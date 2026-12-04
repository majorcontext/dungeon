package vocab

import "errors"

// SizeClass names a box's compute shape.
type SizeClass string

const (
	SizeClassSmall SizeClass = "small"
	SizeClassLarge SizeClass = "large"
)

// Shape is a box's compute request. CPULimitMillis zero means the limit equals CPUMillis.
type Shape struct {
	CPUMillis           int
	CPULimitMillis      int `json:",omitempty"`
	MemoryMiB           int
	EphemeralStorageMiB int `json:",omitempty"`
}

// ShapeByClass is the fleet shape per size class. 11264 MiB, not 12288:
// 12 GiB lands the pod on c4a-highmem-4.
var ShapeByClass = map[SizeClass]Shape{
	SizeClassSmall: {CPUMillis: 3000, MemoryMiB: 11264},
	SizeClassLarge: {CPUMillis: 7000, MemoryMiB: 24576},
}

// RunscShapeByClass is the runsc-profile shape: four small sandboxes fit one c4a-highmem-8 node.
var RunscShapeByClass = map[SizeClass]Shape{
	SizeClassSmall: {CPUMillis: 1750, CPULimitMillis: 7000, MemoryMiB: 12288, EphemeralStorageMiB: 32768},
	SizeClassLarge: {CPUMillis: 7000, MemoryMiB: 24576, EphemeralStorageMiB: 32768},
}

// FleetDefaultSizeClass applies when neither the request nor the owner names a class.
var FleetDefaultSizeClass = SizeClassSmall

// PlacementOverride is the node placement and disk StorageClass a box was
// created with. The zero value means the fleet default.
type PlacementOverride struct {
	MachineFamily    string `json:"machine_family,omitempty"`
	ComputeClass     string `json:"compute_class,omitempty"`
	DiskStorageClass string `json:"disk_storage_class,omitempty"`
}

var (
	ErrGoldenDataSourceNotPersisted     = errors.New("sandbox: golden pvc's persisted spec does not carry any VolumeSnapshot dataSource")
	ErrGoldenSnapshotGenerationMismatch = errors.New("sandbox: golden pvc's persisted dataSource names a different snapshot generation")
)
