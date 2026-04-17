package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseHumanDuration(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
	}{
		{"30m", 30 * time.Minute},
		{"2h", 2 * time.Hour},
		{"1h30m", 90 * time.Minute},
		{"7d", 7 * 24 * time.Hour},
		{"0d", 0},
	}
	for _, tc := range cases {
		got, err := parseHumanDuration(tc.in)
		require.NoError(t, err, "input %q", tc.in)
		assert.Equal(t, tc.want, got, "input %q", tc.in)
	}
}

func TestParseHumanDuration_Invalid(t *testing.T) {
	_, err := parseHumanDuration("nope")
	assert.Error(t, err)
}

func TestFormatAge(t *testing.T) {
	cases := []struct {
		in   time.Duration
		want string
	}{
		{30 * time.Second, "<1m"},
		{5 * time.Minute, "5m"},
		{3 * time.Hour, "3h"},
		{48 * time.Hour, "2d"},
		{10 * 24 * time.Hour, "10d"},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, formatAge(tc.in))
	}
}

func TestBuildGcFilter_RequiresCriterion(t *testing.T) {
	// Reset globals to a known state — cobra shares them across tests.
	saved := struct {
		older              string
		merged, force, dry bool
	}{gcOlderThan, gcMerged, gcForce, gcDryRun}
	t.Cleanup(func() {
		gcOlderThan, gcMerged, gcForce, gcDryRun = saved.older, saved.merged, saved.force, saved.dry
	})

	gcOlderThan, gcMerged, gcForce, gcDryRun = "", false, false, false
	_, err := buildGcFilter()
	require.Error(t, err, "gc with no filter should fail loudly")
	assert.Contains(t, err.Error(), "--older-than or --merged")
}

func TestBuildGcFilter_PopulatesFromFlags(t *testing.T) {
	saved := struct {
		older              string
		merged, force, dry bool
	}{gcOlderThan, gcMerged, gcForce, gcDryRun}
	t.Cleanup(func() {
		gcOlderThan, gcMerged, gcForce, gcDryRun = saved.older, saved.merged, saved.force, saved.dry
	})

	gcOlderThan, gcMerged, gcForce, gcDryRun = "24h", true, true, true
	f, err := buildGcFilter()
	require.NoError(t, err)
	assert.Equal(t, 24*time.Hour, f.OlderThan)
	assert.True(t, f.Merged)
	assert.True(t, f.Force)
	assert.True(t, f.DryRun)
}

func TestBuildGcFilter_RejectsBadDuration(t *testing.T) {
	saved := struct {
		older              string
		merged, force, dry bool
	}{gcOlderThan, gcMerged, gcForce, gcDryRun}
	t.Cleanup(func() {
		gcOlderThan, gcMerged, gcForce, gcDryRun = saved.older, saved.merged, saved.force, saved.dry
	})

	gcOlderThan, gcMerged, gcForce, gcDryRun = "bogus", false, false, false
	_, err := buildGcFilter()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--older-than")
}
