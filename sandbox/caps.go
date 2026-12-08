package sandbox

import "reflect"

// NewCaps keeps a field only when it holds a non-nil value, so a typed nil
// never reads as present.
func NewCaps(c Caps) Caps {
	return Caps{
		Snapshots: present(c.Snapshots),
		Pools:     present(c.Pools),
		Repair:    present(c.Repair),
		Settle:    present(c.Settle),
		Usage:     present(c.Usage),
		PublicURL: present(c.PublicURL),
		Placer:    present(c.Placer),
		Parity:    present(c.Parity),
		Prepull:   present(c.Prepull),
		Exec:      present(c.Exec),
		Files:     present(c.Files),
		Filer:     present(c.Filer),
		Sealer:    present(c.Sealer),
		Pods:      present(c.Pods),
	}
}

func present[T any](v T) T {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Invalid:
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		if !rv.IsNil() {
			return v
		}
	default:
		return v
	}
	var zero T
	return zero
}
