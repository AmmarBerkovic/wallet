// Package testdb starts one MySQL container per test package and applies the
// migration to it. Extracted when a second package needed the same twenty
// seconds of setup; before that it was thirty lines in one TestMain.
package testdb

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	_ "github.com/go-sql-driver/mysql"
	"github.com/testcontainers/testcontainers-go"
	tcmysql "github.com/testcontainers/testcontainers-go/modules/mysql"
)

// DB is the connection every test in the calling package shares. Valid only
// between Run starting and Run returning.
var DB *sql.DB

// Run starts the container, applies every file in migrations/, runs the package's
// tests, and tears the container down. Call it from TestMain:
//
//	func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }
func Run(m *testing.M) int {
	ctx := context.Background()

	migrations, err := migrationPaths()
	if err != nil {
		log.Printf("testdb: %v", err)
		return 1
	}

	PinDockerHost()

	// The schema under test is the migration itself, not a copy of it.
	container, err := tcmysql.Run(ctx, "mysql:8",
		tcmysql.WithDatabase("wallet"),
		tcmysql.WithUsername("wallet"),
		tcmysql.WithPassword("wallet"),
		tcmysql.WithScripts(migrations...),
	)
	if err != nil {
		log.Printf("testdb: start mysql: %v", err)
		return 1
	}
	defer func() {
		if err := testcontainers.TerminateContainer(container); err != nil {
			log.Printf("testdb: terminate mysql: %v", err)
		}
	}()

	// parseTime, because the schema stores DATETIME(6) and the driver hands
	// those back as bytes unless it is asked to parse them. Production DSNs need
	// the same flag; it is a connection-string decision, not a code one.
	dsn, err := container.ConnectionString(ctx, "parseTime=true")
	if err != nil {
		log.Printf("testdb: connection string: %v", err)
		return 1
	}
	DB, err = sql.Open("mysql", dsn)
	if err != nil {
		log.Printf("testdb: open: %v", err)
		return 1
	}
	defer DB.Close()

	if err := DB.PingContext(ctx); err != nil {
		log.Printf("testdb: ping: %v", err)
		return 1
	}
	return m.Run()
}

// migrationPaths walks up to the module root rather than counting ".."s, so a
// package at any depth gets the same files. Glob sorts, and the numbering is
// what makes that ordering meaningful.
func migrationPaths() ([]string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return nil, fmt.Errorf("working directory: %w", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			found, err := filepath.Glob(filepath.Join(dir, "migrations", "*.sql"))
			if err != nil {
				return nil, fmt.Errorf("read migrations: %w", err)
			}
			if len(found) == 0 {
				return nil, fmt.Errorf("no migrations in %s", dir)
			}
			return found, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return nil, fmt.Errorf("no go.mod above %s", dir)
		}
		dir = parent
	}
}

// PinDockerHost names the Docker socket rather than letting it be discovered.
// Go runs test packages in parallel, and concurrent discovery on Windows fails
// for whichever process loses the race, reporting "rootless Docker is not
// supported" — which is not the actual problem. Naming it removes the race.
// Exported because a package that starts a second container has to pin the
// host before it does, and that happens before Run is called.
func PinDockerHost() {
	if runtime.GOOS == "windows" && os.Getenv("DOCKER_HOST") == "" {
		os.Setenv("DOCKER_HOST", "npipe:////./pipe/docker_engine")
	}
}
