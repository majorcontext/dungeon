package cluster

import (
	"strings"
	"testing"
)

func TestNodePlacement_ValidateRejectsMachineFamilyOffPerformance(t *testing.T) {
	for _, class := range []string{"", computeClassBalanced, "Scale-Out"} {
		placement := NodePlacement{ComputeClass: class, MachineFamily: MachineFamilyC4A}
		err := placement.Validate()
		if err == nil {
			t.Errorf("Validate() with class %q = nil, want an error naming the Performance requirement", class)
			continue
		}
		if !strings.Contains(err.Error(), computeClassPerformance) {
			t.Errorf("Validate() with class %q = %q, want the message to name %q", class, err, computeClassPerformance)
		}
	}
}

func TestNodePlacement_ValidateRejectsUnknownMachineFamily(t *testing.T) {
	for _, family := range []string{
		"c5a",
		"C4A",
		"t2a ",
	} {
		placement := NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: family}
		err := placement.Validate()
		if err == nil {
			t.Errorf("Validate() with machine family %q = nil, want an error (not a known family)", family)
			continue
		}
		if !strings.Contains(err.Error(), family) {
			t.Errorf("Validate() with machine family %q = %q, want the message to name it", family, err)
		}
	}
}

func TestNodePlacement_ValidateAcceptsSupportedCombinations(t *testing.T) {
	for _, placement := range []NodePlacement{
		{},
		{ComputeClass: computeClassBalanced},
		{ComputeClass: computeClassPerformance},
		{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyC4A},
		{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyN4},
		{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyC3},
	} {
		if err := placement.Validate(); err != nil {
			t.Errorf("Validate() on %+v = %v, want nil", placement, err)
		}
	}
}

func TestWarmPoolBoxSpec_CarriesPlacement(t *testing.T) {
	placement := NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyC4A}
	spec := testLabels().warmPoolBoxSpec(WarmPoolSpec{Name: "pool", Image: validDigestImage, Placement: placement})

	if spec.Placement != placement {
		t.Errorf("testLabels().warmPoolBoxSpec().Placement = %+v, want %+v", spec.Placement, placement)
	}
}

func TestNodePlacement_ArchFollowsTheMachineFamily(t *testing.T) {
	for _, tc := range []struct {
		name      string
		placement NodePlacement
		want      string
	}{
		{"zero value is amd64", NodePlacement{}, ArchAmd64},
		{"Balanced is amd64", NodePlacement{ComputeClass: computeClassBalanced}, ArchAmd64},
		{"c4a is arm64", NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyC4A}, ArchArm64},
		{"t2a is arm64", NodePlacement{MachineFamily: "t2a"}, ArchArm64},
		{"an unknown family is amd64", NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: "n4"}, ArchAmd64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.placement.Arch(); got != tc.want {
				t.Errorf("Arch() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestResolvePlacement_UnsetOverrideDefersToFleet(t *testing.T) {
	fleet := NodePlacement{ComputeClass: computeClassBalanced}
	if got := resolvePlacement(NodePlacement{}, fleet); got != fleet {
		t.Errorf("resolvePlacement(zero, fleet) = %+v, want fleet %+v", got, fleet)
	}

	fleetC4A := NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyC4A}
	if got := resolvePlacement(NodePlacement{}, fleetC4A); got != fleetC4A {
		t.Errorf("resolvePlacement(zero, fleetC4A) = %+v, want fleetC4A %+v", got, fleetC4A)
	}
}

func TestResolvePlacement_ExplicitOverrideWinsOverFleet(t *testing.T) {
	fleet := NodePlacement{}
	override := NodePlacement{ComputeClass: computeClassPerformance, MachineFamily: MachineFamilyC4A}
	if got := resolvePlacement(override, fleet); got != override {
		t.Errorf("resolvePlacement(override, fleet) = %+v, want override %+v (must win over the fleet default)", got, override)
	}
}
