package qm

import (
	"reflect"
	"testing"

	"github.com/aarondl/sqlboiler/v4/drivers"
	"github.com/aarondl/sqlboiler/v4/queries"
)

func TestInEmptyArgsPreservesCustomParentheses(t *testing.T) {
	t.Parallel()

	q := &queries.Query{}
	queries.SetDialect(q, &drivers.Dialect{LQ: '`', RQ: '`'})
	queries.SetFrom(q, "users")
	WhereIn("(id IN ?", 1, 2).Apply(q)
	OrIn("id in ?)", []any{}...).Apply(q)

	sql, args := queries.BuildQuery(q)
	const want = "SELECT * FROM `users` WHERE ((id IN (?,?)) OR (1=0));"
	if sql != want {
		t.Errorf("want %q, got %q", want, sql)
	}
	if !reflect.DeepEqual(args, []any{1, 2}) {
		t.Errorf("want args %#v, got %#v", []any{1, 2}, args)
	}
}
