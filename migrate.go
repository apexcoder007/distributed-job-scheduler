package scheduler

import (
	"context"
	_ "embed"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/001_init.sql
var initialMigration string

// Migrate applies the idempotent initial schema. Production deployments should
// run migrations as a controlled release step rather than from every replica.
func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	_, err := db.Exec(ctx, initialMigration)
	return err
}
