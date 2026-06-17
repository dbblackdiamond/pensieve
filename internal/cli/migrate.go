package cli

import (
	"errors"
	"fmt"
	"strings"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5" // registers the pgx5:// driver
	"github.com/golang-migrate/migrate/v4/source/iofs"

	"github.com/dbblackdiamond/pensieve/migrations"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// runMigrate applies the embedded golang-migrate migrations to the Postgres
// MetadataStore. The swappable ledger's engine-specific DDL is bootstrapped by
// each timeline adapter, not this set (contract §2.5).
func runMigrate(direction string) error {
	if direction != "up" && direction != "down" {
		return fmt.Errorf("invalid migrate direction %q (want up|down)", direction)
	}
	cfg := LoadConfig()
	if cfg.PostgresConnStr == "" {
		return fmt.Errorf("migrate %s: PENSIEVE_POSTGRES_CONNSTR is required", direction)
	}

	src, err := iofs.New(migrations.FS, ".")
	if err != nil {
		return fmt.Errorf("migrate: load embedded migrations: %w", err)
	}
	m, err := migrate.NewWithSourceInstance("iofs", src, pgxURL(cfg.PostgresConnStr))
	if err != nil {
		return fmt.Errorf("migrate: init: %w", err)
	}
	defer func() { _, _ = m.Close() }()

	switch direction {
	case "up":
		err = m.Up()
	case "down":
		err = m.Down()
	}
	if err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("migrate %s: %w", direction, err)
	}
	logging.Logger().Info("migrations applied", "direction", direction)
	return nil
}

// pgxURL rewrites a postgres:// DSN to the pgx5:// scheme golang-migrate's pgx/v5
// database driver registers under.
func pgxURL(dsn string) string {
	for _, prefix := range []string{"postgres://", "postgresql://"} {
		if rest, ok := strings.CutPrefix(dsn, prefix); ok {
			return "pgx5://" + rest
		}
	}
	return dsn
}
