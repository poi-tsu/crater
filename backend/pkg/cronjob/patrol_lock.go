// Copyright 2026 The Crater Project Team, RAIDS-Lab
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cronjob

import (
	"context"
	"errors"
	"fmt"

	"github.com/robfig/cron/v3"
	"gorm.io/gorm"
	"k8s.io/klog/v2"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/dao/query"
	"github.com/raids-lab/crater/pkg/util"
)

const patrolLockNamespace = ":crater:patrol"

var errPatrolRunning = errors.New("patrol job is already running")

// wrapScheduledPatrol holds a PostgreSQL lock until the callback finishes.
func (cm *CronJobManager) wrapScheduledPatrol(name string, f util.AnyFunc, expected ...scheduleConfig) cron.FuncJob {
	return func() {
		cm.cronMutex.RLock()
		ctx := cm.runContext
		cm.cronMutex.RUnlock()
		if ctx == nil {
			ctx = context.Background()
		}
		if ctx.Err() != nil {
			return
		}
		db := query.GetDB()
		var job model.CronJobConfig
		if err := db.WithContext(ctx).Where("name = ?", name).Take(&job).Error; err != nil {
			klog.ErrorS(err, "Could not load patrol job", "job", name)
			return
		}
		err := db.WithContext(ctx).Connection(func(conn *gorm.DB) error {
			return conn.WithContext(context.WithoutCancel(ctx)).Transaction(func(tx *gorm.DB) error {
				var acquired bool
				if err := tx.WithContext(ctx).Raw(
					"SELECT pg_try_advisory_xact_lock(hashtext(current_schema()::text || ?), CAST(? AS integer))",
					patrolLockNamespace, job.ID,
				).Scan(&acquired).Error; err != nil {
					return fmt.Errorf("acquire patrol lock: %w", err)
				}
				if !acquired {
					return errPatrolRunning
				}
				if len(expected) > 0 {
					var latest model.CronJobConfig
					if err := db.WithContext(ctx).Where("id = ?", job.ID).Take(&latest).Error; err != nil {
						return fmt.Errorf("reload patrol config: %w", err)
					}
					if latest.IsSuspended() || configForJob(&latest) != expected[0] {
						return nil
					}
				}
				wrapFuncWithContext(ctx, name, f)()
				return nil
			})
		})
		if err != nil && !errors.Is(err, errPatrolRunning) {
			klog.ErrorS(err, "Could not execute patrol job", "job", name)
		}
	}
}
