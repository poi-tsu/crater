package cronjob

import (
	"context"
	"errors"
	"fmt"

	"gorm.io/gorm"

	"github.com/raids-lab/crater/dao/model"
)

// Distinct Crater schemas in the same database have independent policy IDs.
const cleanupLockNamespace = ":crater:cleanup"

// ErrCleanupRunning indicates that a cleanup policy already holds its execution lock.
var ErrCleanupRunning = errors.New("cleanup policy is already running")

// withCleanupLock holds a PostgreSQL transaction-scoped advisory lock on one
// connection. Request cancellation stops the operation, while the guard stays
// held until the operation returns and its final record is written.
func withCleanupLock(ctx context.Context, db *gorm.DB, id uint, run func() error) error {
	return db.WithContext(ctx).Connection(func(conn *gorm.DB) error {
		return conn.WithContext(context.WithoutCancel(ctx)).Transaction(func(tx *gorm.DB) error {
			var acquired bool
			err := tx.WithContext(ctx).Raw(
				"SELECT pg_try_advisory_xact_lock(hashtext(current_schema()::text || ?), CAST(? AS integer))",
				cleanupLockNamespace, id).Scan(&acquired).Error
			if err != nil {
				return fmt.Errorf("acquire cleanup policy lock: %w", err)
			}
			if !acquired {
				return ErrCleanupRunning
			}
			return run()
		})
	})
}

func loadCleanupExecutionState(ctx context.Context, db *gorm.DB, configs []*model.CronJobConfig) error {
	cleanupByKey := make(map[uint]*model.CronJobConfig)
	cleanupKeys := make([]uint, 0, len(configs))
	patrolByKey := make(map[uint]*model.CronJobConfig)
	patrolKeys := make([]uint, 0, len(configs))
	for _, conf := range configs {
		switch conf.Type {
		case model.CronJobTypeCleanerFunc:
			cleanupByKey[conf.ID] = conf
			cleanupKeys = append(cleanupKeys, conf.ID)
			// A previous server version stored the transient execution status in this field.
			if conf.Status == model.CronJobConfigStatusRunning {
				conf.Status = model.CronJobConfigStatusIdle
			}
		case model.CronJobTypePatrolFunc:
			patrolByKey[conf.ID] = conf
			patrolKeys = append(patrolKeys, conf.ID)
		default:
			conf.Executing = conf.IsRunning()
		}
	}
	if err := applyAdvisoryLockState(ctx, db, cleanupLockNamespace, cleanupByKey, cleanupKeys, false); err != nil {
		return fmt.Errorf("load cleanup execution state: %w", err)
	}
	if err := applyAdvisoryLockState(ctx, db, patrolLockNamespace, patrolByKey, patrolKeys, true); err != nil {
		return fmt.Errorf("load patrol execution state: %w", err)
	}
	return nil
}

func applyAdvisoryLockState(
	ctx context.Context,
	db *gorm.DB,
	namespace string,
	byKey map[uint]*model.CronJobConfig,
	keys []uint,
	normalizeStaleRunning bool,
) error {
	if len(keys) == 0 {
		return nil
	}
	var active []uint
	if err := db.WithContext(ctx).Raw(`
		SELECT objid::bigint FROM pg_locks
		WHERE locktype = 'advisory' AND granted AND objsubid = 2
		AND classid::bigint = (hashtext(current_schema()::text || ?)::bigint & 4294967295)
		AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
		AND objid::bigint IN ?
	`, namespace, keys).Scan(&active).Error; err != nil {
		return err
	}
	for _, key := range active {
		byKey[key].Executing = true
	}
	if normalizeStaleRunning {
		for _, conf := range byKey {
			if !conf.Executing && conf.Status == model.CronJobConfigStatusRunning {
				conf.Status = model.CronJobConfigStatusIdle
			}
		}
	}
	return nil
}
