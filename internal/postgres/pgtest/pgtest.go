// Package pgtest gives each test its own PostgreSQL database.
package pgtest

import (
	"context"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// EnvURL names the variable that points to a server on which the tests may
// create and drop databases.
const EnvURL = "HOOKRELAY_TEST_DATABASE_URL"

// NewURL creates an empty database and returns its URL. The database is
// dropped when the test ends. Without a server the test is skipped, except
// on CI, where a skipped integration test would go unnoticed.
func NewURL(t *testing.T) string {
	t.Helper()
	server := os.Getenv(EnvURL)
	if server == "" {
		if os.Getenv("CI") != "" {
			t.Fatalf("%s must be set on CI", EnvURL)
		}
		t.Skipf("%s is not set", EnvURL)
	}
	target, err := url.Parse(server)
	if err != nil {
		t.Fatalf("%s is not a URL", EnvURL)
	}

	name := "hookrelay_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	exec(t, server, "CREATE DATABASE "+name)
	t.Cleanup(func() { exec(t, server, "DROP DATABASE "+name+" WITH (FORCE)") })

	target.Path = "/" + name
	return target.String()
}

func exec(t *testing.T, server, sql string) {
	t.Helper()
	ctx := context.Background() // t.Context is already canceled during cleanup
	conn, err := pgx.Connect(ctx, server)
	if err != nil {
		t.Fatalf("connect to the test server: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}
