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
	"sync/atomic"
	"testing"
	"time"

	. "github.com/bytedance/mockey"
	"gorm.io/datatypes"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/dao/query"
	"github.com/raids-lab/crater/internal/testpostgres"
	"github.com/raids-lab/crater/pkg/cleaner"
)

func setupCronJobTestDB(t *testing.T, models ...any) *model.CronJobConfig {
	t.Helper()
	db := testpostgres.Open(t, models...)
	if query.Q.Available() {
		previous := query.Q.DB()
		t.Cleanup(func() { query.SetDefault(previous) })
	}
	query.SetDefault(db)
	dbMock := Mock(query.GetDB).Return(db).Build()
	t.Cleanup(func() { dbMock.UnPatch() })
	return &model.CronJobConfig{
		Name: "trigger-billing-base-loop-job", Type: model.CronJobTypePatrolFunc,
		Spec: "*/1 * * * *", Status: model.CronJobConfigStatusIdle,
		Config: datatypes.JSON(`{"b": 2, "a": 1}`),
	}
}

func TestPatrolLockAcrossManagers(t *testing.T) {
	job := setupCronJobTestDB(t, &model.CronJobConfig{}, &model.CronJobRecord{})
	if err := query.GetDB().Create(job).Error; err != nil {
		t.Fatal(err)
	}
	first := NewCronJobManager(nil, nil, nil, nil, nil, nil)
	second := NewCronJobManager(nil, nil, nil, nil, nil, nil)
	entered := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan struct{})
	var calls atomic.Int32
	work := func(ctx context.Context) (any, error) {
		count := calls.Add(1)
		if count == 1 {
			close(entered)
			<-release
		}
		return count, ctx.Err()
	}
	go func() {
		first.wrapScheduledPatrol(job.Name, work)()
		close(finished)
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first patrol did not start")
	}
	second.wrapScheduledPatrol(job.Name, work)()
	if calls.Load() != 1 {
		t.Fatal("another manager entered the running patrol")
	}
	active, err := second.GetCronjobConfigs(t.Context(), []string{job.Name}, nil, nil, nil)
	if err != nil || len(active) != 1 || !active[0].Executing {
		t.Fatalf("running patrol state = %+v, error = %v", active, err)
	}
	close(release)
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("first patrol did not finish")
	}
	second.wrapScheduledPatrol(job.Name, work)()
	if calls.Load() != 2 {
		t.Fatal("patrol could not resume after lock release")
	}
	canonical := normalizeConfigJSON(datatypes.JSON(`{"a":1,"b":2}`))
	second.wrapScheduledPatrol(job.Name, work, scheduleConfig{jobType: job.Type, spec: job.Spec, config: canonical})()
	if calls.Load() != 3 {
		t.Fatal("canonical jsonb config did not match expected schedule config")
	}
	second.wrapScheduledPatrol(job.Name, work, scheduleConfig{jobType: job.Type, spec: "0 16 * * *", config: canonical})()
	if calls.Load() != 3 {
		t.Fatal("stale schedule executed after spec changed")
	}
	different := normalizeConfigJSON(datatypes.JSON(`{"a":9,"b":2}`))
	second.wrapScheduledPatrol(job.Name, work, scheduleConfig{jobType: job.Type, spec: job.Spec, config: different})()
	if calls.Load() != 3 {
		t.Fatal("stale schedule executed after config changed")
	}
}

func TestPatrolLockCancellationAndStaleStatus(t *testing.T) {
	job := setupCronJobTestDB(t, &model.CronJobConfig{}, &model.CronJobRecord{})
	db := query.GetDB()
	if err := db.Create(job).Error; err != nil {
		t.Fatal(err)
	}
	first := NewCronJobManager(nil, nil, nil, nil, nil, nil)
	second := NewCronJobManager(nil, nil, nil, nil, nil, nil)
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first.runContext = runCtx

	var calls atomic.Int32
	work := func(context.Context) (any, error) {
		cancel()
		return calls.Add(1), nil
	}
	first.wrapScheduledPatrol(job.Name, work)()

	var recordCount int64
	if err := db.Model(&model.CronJobRecord{}).Where("name = ?", job.Name).Count(&recordCount).Error; err != nil {
		t.Fatal(err)
	}
	if recordCount != 1 {
		t.Fatalf("expected 1 patrol record after cancellation, got %d", recordCount)
	}
	var refreshed model.CronJobConfig
	if err := db.Where("name = ?", job.Name).First(&refreshed).Error; err != nil {
		t.Fatal(err)
	}
	if refreshed.Status != model.CronJobConfigStatusIdle {
		t.Fatalf("expected patrol status idle after canceled finalization, got %s", refreshed.Status)
	}

	if err := db.Model(&model.CronJobConfig{}).
		Where("name = ?", job.Name).
		Update("status", model.CronJobConfigStatusRunning).Error; err != nil {
		t.Fatal(err)
	}
	configs, err := second.GetCronjobConfigs(t.Context(), []string{job.Name}, nil, nil, nil)
	if err != nil || len(configs) != 1 || configs[0].Executing || configs[0].Status != model.CronJobConfigStatusIdle {
		t.Fatalf("stale patrol state = %+v, error = %v", configs, err)
	}
}

func TestReconcileCronJobsAcrossReplicas(t *testing.T) {
	db := testpostgres.Open(t, &model.CronJobConfig{})
	if query.Q.Available() {
		previous := query.Q.DB()
		t.Cleanup(func() { query.SetDefault(previous) })
	}
	query.SetDefault(db)
	dbMock := Mock(query.GetDB).Return(db).Build()
	t.Cleanup(func() { dbMock.UnPatch() })
	job := &model.CronJobConfig{
		Name: cleaner.CLEAN_WAITING_JUPYTER_JOB, Type: model.CronJobTypeCleanerFunc,
		Spec: "*/5 * * * *", Status: model.CronJobConfigStatusIdle,
		Config: datatypes.JSON(`{"waitMinitues":5}`),
	}
	if err := db.Create(job).Error; err != nil {
		t.Fatal(err)
	}
	leader := NewCronJobManager(nil, nil, nil, nil, nil, nil)
	leader.scheduling = true
	leader.reconcileCronJobs(context.Background())
	first := leader.entries[job.Name]
	if first == 0 {
		t.Fatal("initial job was not scheduled")
	}
	leader.reconcileCronJobs(context.Background())
	if leader.entries[job.Name] != first {
		t.Fatal("unchanged job was rescheduled")
	}
	follower := NewCronJobManager(nil, nil, nil, nil, nil, nil)
	newSpec := "0 16 * * *"
	if err := follower.UpdateJobConfig(nil, job.Name, nil, &newSpec, nil, nil); err != nil {
		t.Fatal(err)
	}
	leader.reconcileCronJobs(context.Background())
	if leader.entries[job.Name] == first {
		t.Fatal("leader did not apply follower update")
	}
	compactConfig := `{"waitMinitues":10}`
	if err := leader.UpdateJobConfig(nil, job.Name, nil, nil, nil, &compactConfig); err != nil {
		t.Fatal(err)
	}
	afterJSONUpdate := leader.entries[job.Name]
	leader.reconcileCronJobs(context.Background())
	if leader.entries[job.Name] != afterJSONUpdate {
		t.Fatal("leader rescheduled job due to jsonb formatting difference")
	}
	status := model.CronJobConfigStatusSuspended
	if err := follower.UpdateJobConfig(nil, job.Name, nil, nil, &status, nil); err != nil {
		t.Fatal(err)
	}
	leader.reconcileCronJobs(context.Background())
	if _, ok := leader.entries[job.Name]; ok {
		t.Fatal("suspended job remains scheduled")
	}
	status = model.CronJobConfigStatusIdle
	if err := follower.UpdateJobConfig(nil, job.Name, nil, nil, &status, nil); err != nil {
		t.Fatal(err)
	}
	leader.reconcileCronJobs(context.Background())
	if _, ok := leader.entries[job.Name]; !ok {
		t.Fatal("resumed job was not scheduled")
	}
}
