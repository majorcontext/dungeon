//go:build !linux

package main

import "errors"

func execHost([]string) error {
	return errors.New("host commands need linux")
}
