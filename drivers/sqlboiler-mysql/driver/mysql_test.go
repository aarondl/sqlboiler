// These tests assume there is a user sqlboiler_test_user and a database
// by the name of sqlboiler_test that it has full R/W rights to.
// In order to create this you can use the following steps from a root
// mysql account:
//
//   create user sqlboiler_driver_user identified by 'sqlboiler';
//   create database sqlboiler_driver_test;
//   grant all privileges on sqlboiler_driver_test.* to sqlboiler_driver_user;

package driver

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"text/template"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"github.com/aarondl/sqlboiler/v4/drivers"
)

var (
	flagOverwriteGolden = flag.Bool("overwrite-golden", false, "Overwrite the golden file with the current execution results")

	envHostname = drivers.DefaultEnv("DRIVER_HOSTNAME", "localhost")
	envPort     = drivers.DefaultEnv("DRIVER_PORT", "3306")
	envUsername = drivers.DefaultEnv("DRIVER_USER", "sqlboiler_driver_user")
	envPassword = drivers.DefaultEnv("DRIVER_PASS", "sqlboiler")
	envDatabase = drivers.DefaultEnv("DRIVER_DB", "sqlboiler_driver_test")
)

func TestDriver(t *testing.T) {
	b, err := os.ReadFile("testdatabase.sql")
	if err != nil {
		t.Fatal(err)
	}

	out := &bytes.Buffer{}
	createDB := exec.Command("mysql", "-h", envHostname, "-P", envPort, "-u", envUsername, fmt.Sprintf("-p%s", envPassword), envDatabase)
	createDB.Stdout = out
	createDB.Stderr = out
	createDB.Stdin = bytes.NewReader(b)

	if err := createDB.Run(); err != nil {
		t.Logf("mysql output:\n%s\n", out.Bytes())
		t.Fatal(err)
	}
	t.Logf("mysql output:\n%s\n", out.Bytes())

	tests := []struct {
		name       string
		config     drivers.Config
		goldenJson string
	}{
		{
			name: "default",
			config: drivers.Config{
				"user":    envUsername,
				"pass":    envPassword,
				"dbname":  envDatabase,
				"host":    envHostname,
				"port":    envPort,
				"sslmode": "false",
				"schema":  envDatabase,
			},
			goldenJson: "mysql.golden.json",
		},
		{
			name: "enum_types",
			config: drivers.Config{
				"user":           envUsername,
				"pass":           envPassword,
				"dbname":         envDatabase,
				"host":           envHostname,
				"port":           envPort,
				"sslmode":        "false",
				"schema":         envDatabase,
				"add-enum-types": true,
			},
			goldenJson: "mysql.golden.enums.json",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &MySQLDriver{}
			info, err := p.Assemble(tt.config)
			if err != nil {
				t.Fatal(err)
			}

			got, err := json.MarshalIndent(info, "", "\t")
			if err != nil {
				t.Fatal(err)
			}

			if *flagOverwriteGolden {
				if err = os.WriteFile(tt.goldenJson, got, 0664); err != nil {
					t.Fatal(err)
				}
				t.Log("wrote:", string(got))
				return
			}

			want, err := os.ReadFile(tt.goldenJson)
			if err != nil {
				t.Fatal(err)
			}

			require.JSONEq(t, string(want), string(got))
		})
	}

	t.Run("whitelist table, blacklist column", func(t *testing.T) {
		p := &MySQLDriver{}
		config := drivers.Config{
			"user":    envUsername,
			"pass":    envPassword,
			"dbname":  envDatabase,
			"host":    envHostname,
			"port":    envPort,
			"sslmode": "false",
			"schema":  envDatabase,
			"whitelist": []string{"magic"},
			"blacklist": []string{"magic.string_three"},
		}
		info, err := p.Assemble(config)
		require.NoError(t, err)
		found := false
		for _, tbl := range info.Tables {
			if tbl.Name == "magic" {
				for _, col := range tbl.Columns {
					if col.Name == "string_three" {
						found = true
					}
				}
			}
		}
		require.False(t, found, "blacklisted column 'string_three' should not be present in table 'magic'")
	})
}

// TestTableNames_RowsErr verifies that TableNames propagates errors returned
// by rows.Err() after the row-iteration loop. A RowError on the first row
// simulates a mid-iteration failure (e.g. a dropped connection) and the test
// asserts that the caller receives the underlying error instead of a nil.
func TestTableNames_RowsErr(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	simulatedErr := fmt.Errorf("simulated row iteration error")

	rows := sqlmock.NewRows([]string{"table_name"}).
		AddRow("table1").
		RowError(0, simulatedErr)

	mock.ExpectQuery(`select table_name from information_schema\.tables`).
		WithArgs("testschema").
		WillReturnRows(rows)

	m := &MySQLDriver{conn: db}
	_, err = m.TableNames("testschema", nil, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "simulated row iteration error")
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestViewNames_RowsErr verifies that ViewNames propagates errors returned
// by rows.Err() after the row-iteration loop. A RowError on the first row
// simulates a mid-iteration failure and the test asserts that the caller
// receives the underlying error instead of a nil.
func TestViewNames_RowsErr(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	simulatedErr := fmt.Errorf("simulated row iteration error")

	rows := sqlmock.NewRows([]string{"table_name"}).
		AddRow("view1").
		RowError(0, simulatedErr)

	mock.ExpectQuery(`select table_name from information_schema\.views`).
		WithArgs("testschema").
		WillReturnRows(rows)

	m := &MySQLDriver{conn: db}
	_, err = m.ViewNames("testschema", nil, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "simulated row iteration error")
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestColumns_RowsErr verifies that Columns propagates errors returned by
// rows.Err() after the row-iteration loop. A RowError on the first row
// simulates a mid-iteration failure and the test asserts that the caller
// receives the underlying error instead of a nil.
func TestColumns_RowsErr(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	simulatedErr := fmt.Errorf("simulated row iteration error")

	rows := sqlmock.NewRows([]string{
		"column_name", "column_type", "column_comment", "data_type",
		"column_default", "is_nullable", "is_generated", "is_unique",
	}).
		AddRow("id", "int", "", "int", nil, false, false, true).
		RowError(0, simulatedErr)

	mock.ExpectQuery(`select\s+c\.column_name`).
		WithArgs("test_table", "test_table", "testschema", "testschema", "testschema", "testschema", "test_table", "test_table", "testschema").
		WillReturnRows(rows)

	m := &MySQLDriver{conn: db}
	_, err = m.Columns("testschema", "test_table", nil, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "simulated row iteration error")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestUniqueKeyInfo(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	rows := sqlmock.NewRows([]string{"constraint_name", "column_name"}).
		AddRow("PRIMARY", "id").
		AddRow("uk_node", "node_id").
		AddRow("uk_node", "node_type")

	mock.ExpectQuery(`select tc\.constraint_name, kcu\.column_name`).
		WithArgs("events", "testschema").
		WillReturnRows(rows)

	m := &MySQLDriver{conn: db}
	keys, err := m.UniqueKeyInfo("testschema", "events")
	require.NoError(t, err)
	require.Equal(t, [][]string{
		{"id"},
		{"node_id", "node_type"},
	}, keys)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestUniqueKeyInfo_RowsErr(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	rows := sqlmock.NewRows([]string{"constraint_name", "column_name"}).
		AddRow("uk_node", "node_id").
		RowError(0, fmt.Errorf("row iteration failed"))

	mock.ExpectQuery(`select tc\.constraint_name, kcu\.column_name`).
		WithArgs("events", "testschema").
		WillReturnRows(rows)

	m := &MySQLDriver{conn: db}
	_, err = m.UniqueKeyInfo("testschema", "events")
	require.Error(t, err)
	require.Contains(t, err.Error(), "row iteration failed")
	require.NoError(t, mock.ExpectationsWereMet())
}

type testTableAlias struct {
	UpSingular   string
	DownSingular string
	UpPlural     string
}

func (a testTableAlias) Column(s string) string { return s }

type testAliases struct{}

func (testAliases) Table(string) testTableAlias {
	return testTableAlias{
		UpSingular:   "Event",
		DownSingular: "event",
		UpPlural:     "Events",
	}
}

type testTemplateData struct {
	Table struct {
		Name             string
		IsView           bool
		ViewCapabilities drivers.ViewCapabilities
		Columns          []drivers.Column
		PKey             *drivers.PrimaryKey
		UniqueKeys       [][]string
		CanLastInsertID  bool
	}
	Aliases   testAliases
	PkgName   string
	LQ, RQ    string
	AddGlobal bool
	AddPanic  bool
	NoContext bool
	NoHooks   bool
}

func (testTemplateData) SchemaTable(s string) string { return s }

func TestUpsertTemplateIncludesCompositeUniqueColumnSets(t *testing.T) {
	rawTpl, err := templates.ReadFile("override/main/17_upsert.go.tpl")
	require.NoError(t, err)

	tpl, err := template.New("upsert").Funcs(template.FuncMap{
		"filterColumnsByAuto": func(_ bool, _ []drivers.Column) bool { return false },
	}).Parse(string(rawTpl) + `{{define "timestamp_upsert_helper"}}{{end}}`)
	require.NoError(t, err)

	data := testTemplateData{
		PkgName: "models",
		LQ:      "`",
		RQ:      "`",
	}
	data.Table.Name = "events"
	data.Table.Columns = []drivers.Column{
		{Name: "id", Type: "int", Unique: true},
		{Name: "node_id", Type: "int"},
		{Name: "node_type", Type: "string"},
	}
	data.Table.PKey = &drivers.PrimaryKey{Columns: []string{"id"}}
	data.Table.UniqueKeys = [][]string{{"id"}, {"node_id", "node_type"}}

	var buf bytes.Buffer
	require.NoError(t, tpl.Execute(&buf, data))
	rendered := buf.String()
	require.Contains(t, rendered, "var mySQLEventUniqueColumnSets = [][]string{")
	require.Contains(t, rendered, "\"node_id\",\n\t\t\"node_type\",")
	require.Contains(t, rendered, "for _, set := range mySQLEventUniqueColumnSets")
}
