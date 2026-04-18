package substrate

import (
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadMigrations_Embedded(t *testing.T) {
	migs, err := loadMigrations(migrationsFS)
	require.NoError(t, err)
	require.NotEmpty(t, migs, "at least one embedded migration expected")

	// Expect a contiguous 1..N sequence starting at 1.
	for i, m := range migs {
		assert.Equal(t, i+1, m.version, "migration %q has unexpected version", m.name)
		assert.NotEmpty(t, m.name)
		assert.NotEmpty(t, m.sql)
	}

	// Ensure the 0002 migration mentions gate_index so the bootstrap
	// detection and the migration agree on the column name.
	var have0002 bool
	for _, m := range migs {
		if m.version == 2 {
			have0002 = true
			assert.Contains(t, m.sql, "gate_index")
		}
	}
	assert.True(t, have0002, "migration 0002 should be present")
}

func TestLoadMigrations_OrdersByVersion(t *testing.T) {
	fs := fstest.MapFS{
		"migrations/0002_b.sql": {Data: []byte("-- two")},
		"migrations/0001_a.sql": {Data: []byte("-- one")},
		"migrations/0003_c.sql": {Data: []byte("-- three")},
	}

	migs, err := loadMigrations(fs)
	require.NoError(t, err)
	require.Len(t, migs, 3)
	assert.Equal(t, []int{1, 2, 3}, []int{migs[0].version, migs[1].version, migs[2].version})
	assert.Equal(t, "0001_a", migs[0].name)
}

func TestLoadMigrations_RejectsNonContiguous(t *testing.T) {
	fs := fstest.MapFS{
		"migrations/0001_a.sql": {Data: []byte("-- one")},
		"migrations/0003_c.sql": {Data: []byte("-- three")},
	}

	_, err := loadMigrations(fs)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "contiguous")
}

func TestLoadMigrations_RejectsMalformedFilename(t *testing.T) {
	fs := fstest.MapFS{
		"migrations/notaversion.sql": {Data: []byte("-- bad")},
	}

	_, err := loadMigrations(fs)
	require.Error(t, err)
}

func TestLoadMigrations_SkipsNonSQL(t *testing.T) {
	fs := fstest.MapFS{
		"migrations/0001_a.sql": {Data: []byte("-- one")},
		"migrations/README.md":  {Data: []byte("notes")},
	}

	migs, err := loadMigrations(fs)
	require.NoError(t, err)
	require.Len(t, migs, 1)
}

func TestEscapeLike(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"plain", "plain"},
		{"with_underscore", `with\_underscore`},
		{"50%", `50\%`},
		{`back\slash`, `back\\slash`},
		{"it's", `it\'s`},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, escapeLike(c.in), "escapeLike(%q)", c.in)
	}
}

func TestMigrationName_KnownVersion(t *testing.T) {
	migs := []migration{
		{version: 1, name: "0001_initial"},
		{version: 2, name: "0002_add_gate_index"},
	}
	assert.Equal(t, "0001_initial", migrationName(migs, 1))
	assert.Equal(t, "0002_add_gate_index", migrationName(migs, 2))
}

func TestMigrationName_UnknownVersionFallback(t *testing.T) {
	assert.Equal(t, "0007_bootstrapped", migrationName(nil, 7))
}
