//go:build !linux

package main

import (
	"context"
	"errors"
)

var errNotLinux = errors.New("scratch volumes need linux")

type otherHost struct{}

func newHost(string) host { return otherHost{} }

func (otherHost) holds(string, string) (bool, bool, error) { return false, false, errNotLinux }
func (otherHost) inUse(string) (bool, error)               { return false, errNotLinux }
func (otherHost) mkfs(context.Context, string) error       { return errNotLinux }
func (otherHost) mount(string, string) error               { return errNotLinux }
func (otherHost) unmount(string) error                     { return errNotLinux }
func (otherHost) detach(string) error                      { return errNotLinux }
