package models

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/aarondl/sqlboiler/v4/boil"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

func TestTimeColumns(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("sqlite", os.Getenv("SQLBOILER_TEST_DB"))
	require.NoError(t, err)
	defer db.Close()

	event := Event{ID: 1}
	require.NoError(t, event.Insert(ctx, db, boil.Infer()))
	require.NoError(t, event.Reload(ctx, db))
	_, err = time.Parse(time.TimeOnly, event.Started)
	require.NoError(t, err)
	require.True(t, event.UpdatedAt.Valid)
	require.Equal(t, event.Started, event.UpdatedAt.String)

	event = Event{ID: 2, Started: "09:15:00"}
	event.UpdatedAt.SetValid("11:20:00")
	require.NoError(t, event.Insert(ctx, db, boil.Infer()))
	require.NoError(t, event.Reload(ctx, db))
	require.Equal(t, "09:15:00", event.Started)
	require.Equal(t, "11:20:00", event.UpdatedAt.String)

	event.UpdatedAt.SetValid("override")
	_, err = event.Update(ctx, db, boil.Infer())
	require.NoError(t, err)
	require.NoError(t, event.Reload(ctx, db))
	require.Equal(t, "09:15:00", event.Started)
	require.True(t, event.UpdatedAt.Valid)
	_, err = time.Parse(time.TimeOnly, event.UpdatedAt.String)
	require.NoError(t, err)

	event.UpdatedAt.SetValid("override")
	require.NoError(t, event.Upsert(ctx, db, true, []string{"id"}, boil.Infer(), boil.Infer()))
	require.NoError(t, event.Reload(ctx, db))
	require.Equal(t, "09:15:00", event.Started)
	require.True(t, event.UpdatedAt.Valid)
	_, err = time.Parse(time.TimeOnly, event.UpdatedAt.String)
	require.NoError(t, err)

	event.UpdatedAt.SetValid("08:00:00")
	_, err = event.Update(boil.SkipTimestamps(ctx), db, boil.Infer())
	require.NoError(t, err)
	require.NoError(t, event.Reload(ctx, db))
	require.Equal(t, "08:00:00", event.UpdatedAt.String)
}
