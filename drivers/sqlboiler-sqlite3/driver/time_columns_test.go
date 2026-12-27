package driver

import (
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/aarondl/sqlboiler/v4/boilingcore"
	"github.com/aarondl/sqlboiler/v4/drivers"
	"github.com/aarondl/sqlboiler/v4/importers"
	"github.com/stretchr/testify/require"
)

func TestTimeAutoColumns(t *testing.T) {
	if testing.Short() {
		t.Skip("compiles and runs generated models")
	}

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "events.db")
	db, err := sql.Open("sqlite", dbPath)
	require.NoError(t, err)
	_, err = db.Exec(`CREATE TABLE events (
		id INTEGER PRIMARY KEY NOT NULL,
		started TIME NOT NULL,
		updated_at TIME
	)`)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	state, err := boilingcore.New(&boilingcore.Config{
		DriverName:   "sqlite3",
		DriverConfig: drivers.Config{drivers.ConfigDBName: dbPath},
		OutFolder:    dir,
		PkgName:      "models",
		NoTests:      true,
		Imports:      importers.NewDefaultImports(),
		AutoColumns:  boilingcore.AutoColumns{Created: "started"},
	})
	require.NoError(t, err)
	require.NoError(t, state.Run())

	// Compile the generated package against the checkout's module and exercise
	// the same SQLite driver that will read the values back.
	fixture, err := os.ReadFile(filepath.Join("testdata", "time_columns_test.go"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "time_columns_test.go"), fixture, 0600))
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	require.NoError(t, err)
	cmd := exec.Command("go", append([]string{"test"}, files...)...)
	cmd.Env = append(os.Environ(), "SQLBOILER_TEST_DB="+dbPath)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
}
