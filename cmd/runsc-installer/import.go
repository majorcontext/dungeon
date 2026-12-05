package main

import (
	"bytes"
	"fmt"

	"github.com/pelletier/go-toml/v2"
	"github.com/pelletier/go-toml/v2/unstable"
)

const containerdImport = "/etc/containerd/conf.d/*.toml"
const containerdMain = "/host/etc/containerd/config.toml"

func ensureContainerdImport(data []byte) ([]byte, error) {
	out, err := updateContainerdImport(data)
	if err != nil {
		return nil, err
	}
	var config map[string]any
	if err := toml.Unmarshal(out, &config); err != nil {
		return nil, fmt.Errorf("validate containerd config: %w", err)
	}
	return out, nil
}

func updateContainerdImport(data []byte) ([]byte, error) {
	var config map[string]any
	if err := toml.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("parse containerd config: %w", err)
	}
	value, exists := config["imports"]
	if !exists {
		return addContainerdImport(data)
	}
	imports, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("containerd imports must be an array of strings")
	}
	found := false
	for _, entry := range imports {
		s, ok := entry.(string)
		if !ok {
			return nil, fmt.Errorf("containerd imports must be an array of strings")
		}
		if s == containerdImport {
			found = true
		}
	}
	if found {
		return data, nil
	}
	end, _, found := topLevelKeyEnd(data, "imports")
	if !found {
		return nil, fmt.Errorf("cannot locate containerd imports array")
	}
	eq := bytes.IndexByte(data[end:], '=')
	if eq < 0 {
		return nil, fmt.Errorf("cannot locate containerd imports array")
	}
	start := end + eq + 1
	for start < len(data) && (data[start] == ' ' || data[start] == '\t') {
		start++
	}
	if start == len(data) || data[start] != '[' {
		return nil, fmt.Errorf("cannot locate containerd imports array")
	}
	pos := start + 1
	out := make([]byte, 0, len(data)+len(containerdImport)+4)
	out = append(out, data[:pos]...)
	out = append(out, []byte("\""+containerdImport+"\", ")...)
	out = append(out, data[pos:]...)
	return out, nil
}

func addContainerdImport(data []byte) ([]byte, error) {
	end, kind, found := topLevelKeyEnd(data, "version")
	if !found {
		return append([]byte("imports = [\""+containerdImport+"\"]\n"), data...), nil
	}
	if kind != unstable.Integer {
		return nil, fmt.Errorf("containerd version must be an integer")
	}
	lineEnd := bytes.IndexByte(data[end:], '\n')
	if lineEnd < 0 {
		return append(append(bytes.Clone(data), '\n'), []byte("imports = [\""+containerdImport+"\"]\n")...), nil
	}
	pos := end + lineEnd + 1
	out := append(bytes.Clone(data[:pos]), []byte("imports = [\""+containerdImport+"\"]\n")...)
	return append(out, data[pos:]...), nil
}

func topLevelKeyEnd(data []byte, name string) (int, unstable.Kind, bool) {
	var p unstable.Parser
	p.Reset(data)
	for p.NextExpression() {
		n := p.Expression()
		if n.Kind == unstable.Table || n.Kind == unstable.ArrayTable {
			break
		}
		if n.Kind != unstable.KeyValue {
			continue
		}
		key := n.Key()
		if !key.Next() || !bytes.Equal(key.Node().Data, []byte(name)) {
			continue
		}
		end := int(key.Node().Raw.Offset) + int(key.Node().Raw.Length)
		if !key.Next() {
			return end, n.Value().Kind, true
		}
	}
	return 0, unstable.Invalid, false
}
