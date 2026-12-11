package agentduet

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// AtCap selects what a scheduled task run does when the connector is at its session cap.
type AtCap string

// Supported session-cap policies for scheduled tasks.
const (
	AtCapSkip          AtCap = "SKIP"
	AtCapWait          AtCap = "WAIT"
	maxSeenScheduleIDs       = 1024
	maxScheduleDelay         = 30 * 24 * time.Hour
)

var (
	declareTimeout     = 5 * time.Second
	declareRetryDelays = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second}
	cancelRetryDelays  = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second}
)

// ScheduleFire describes one triggered run of a scheduled cron or timer task.
// Adopt its session slot with OpenSession using SessionID (or NewSessionID) and FromAddress.
type ScheduleFire struct {
	ID, TaskID, Kind, SubscriberID, Name, SessionID string
	Seq                                             int64
	ScheduledAt, FiredAt                            time.Time
	FromAddress                                     Address
}

// ScheduleNotice describes a task-level notice such as a missed fire.
// ScheduledAt is zero when absent on the wire (for example, reason "no_declarer").
type ScheduleNotice struct {
	ID, Notice, TaskID, Kind, SubscriberID, Name, FireID, Reason string
	Seq                                                          int64
	ScheduledAt                                                  time.Time
}

// ScheduleSetResult reports the server's response to Scheduler.Set.
// NextFireAt is zero when absent on the wire.
type ScheduleSetResult struct {
	TaskID     string
	NextFireAt time.Time
	Armed      bool
	Seq        int64
}

// ScheduledOptions configures timezone and session-cap behavior for a cron task.
type ScheduledOptions struct {
	Timezone string
	AtCap    AtCap
}

// TimerOptions configures an optional initial delay for a timer task.
type TimerOptions struct{ InitialDelay *time.Duration }

// ScheduleSetOptions arms a timer task using either Delay or At.
type ScheduleSetOptions struct {
	Delay    *time.Duration
	At       *time.Time
	AtCap    AtCap
	FromFire string
	IfIdle   bool
}

// ScheduledHandler, TimerHandler, and ScheduleNoticeHandler handle scheduled task events.
// A TimerHandler returning a non-nil delay re-arms the task from that fire; nil or an error leaves it idle.
type (
	ScheduledHandler      func(context.Context, ScheduleFire) error
	TimerHandler          func(context.Context, ScheduleFire) (*time.Duration, error)
	ScheduleNoticeHandler func(context.Context, ScheduleNotice) error
)

type scheduleContextKey struct{}
type scheduleTaskHandle struct {
	done, disconnecting chan struct{}
	finishAfterShutdown bool // guarded by manager.mu
}
type scheduleKey struct{ sub, name string }
type scheduledTask struct {
	entry        Object
	timer        bool
	cronHandler  ScheduledHandler
	timerHandler TimerHandler
	initialDelay *time.Duration
}
type scheduleState struct {
	tasks         map[scheduleKey]scheduledTask
	order         []scheduleKey
	notices       []ScheduleNoticeHandler
	seen          map[string]struct{}
	seenRing      [maxSeenScheduleIDs]string
	seenIdx       int
	owner         map[scheduleKey]bool
	ownerFrame    map[scheduleKey]uint64
	roleFrame     uint64
	declareCancel context.CancelFunc
}

// Scheduler arms and cancels timer tasks for its SessionManager.
type Scheduler struct{ sm *SessionManager }

// Schedule returns the connector's scheduler for arming and canceling timer tasks.
func (sm *SessionManager) Schedule() *Scheduler { return &Scheduler{sm: sm} }

// OnScheduled declares a recurring cron task for (subscriberID, name).
func (sm *SessionManager) OnScheduled(name, subscriberID, cron string, opts ScheduledOptions, h ScheduledHandler) error {
	cron = strings.TrimSpace(cron)
	tz, atCap := opts.Timezone, opts.AtCap
	if tz == "" {
		tz = "UTC"
	}
	if atCap == "" {
		atCap = AtCapSkip
	}
	if h == nil || !validTaskKey(name, subscriberID) || !validCron(cron) || (atCap != AtCapSkip && atCap != AtCapWait) || tz == "Local" || strings.TrimSpace(tz) != tz {
		return ErrInvalidRequest
	}
	if _, err := time.LoadLocation(tz); err != nil {
		return fmt.Errorf("%w: invalid timezone", ErrInvalidRequest)
	}
	entry := Object{"subscriber": subscriberID, "name": name, "schedule": Object{"cron": cron, "timezone": tz}, "atCap": atCap}
	return sm.addScheduledTask(scheduleKey{subscriberID, name}, scheduledTask{entry: entry, cronHandler: h})
}

// OnTimer declares a timer task handler for (subscriberID, name).
func (sm *SessionManager) OnTimer(name, subscriberID string, opts TimerOptions, h TimerHandler) error {
	if h == nil || !validTaskKey(name, subscriberID) {
		return ErrInvalidRequest
	}
	var initial *time.Duration
	if opts.InitialDelay != nil {
		if *opts.InitialDelay < 0 || *opts.InitialDelay > maxScheduleDelay {
			return fmt.Errorf("%w: delay must be between 0 and 30 days", ErrInvalidRequest)
		}
		d := *opts.InitialDelay
		initial = &d
	}
	entry := Object{"subscriber": subscriberID, "name": name, "kind": "timer"}
	return sm.addScheduledTask(scheduleKey{subscriberID, name}, scheduledTask{entry: entry, timer: true, timerHandler: h, initialDelay: initial})
}

// OnScheduleNotice registers a handler for task notices such as missed fires.
func (sm *SessionManager) OnScheduleNotice(h ScheduleNoticeHandler) {
	if h != nil {
		sm.mu.Lock()
		sm.schedule.notices = append(sm.schedule.notices, h)
		sm.mu.Unlock()
	}
}
func (sm *SessionManager) addScheduledTask(key scheduleKey, task scheduledTask) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.schedule.tasks == nil {
		sm.schedule.tasks = make(map[scheduleKey]scheduledTask)
	}
	if _, exists := sm.schedule.tasks[key]; exists {
		return fmt.Errorf("%w: duplicate scheduled task", ErrInvalidRequest)
	}
	sm.schedule.tasks[key] = task
	sm.schedule.order = append(sm.schedule.order, key)
	return nil
}

// Set creates or re-arms a timer task.
func (s *Scheduler) Set(ctx context.Context, name, subscriberID string, opts ScheduleSetOptions) (ScheduleSetResult, error) {
	if !validTaskKey(name, subscriberID) || (opts.Delay == nil) == (opts.At == nil) {
		return ScheduleSetResult{}, ErrInvalidRequest
	}
	data := Object{"subscriber": subscriberID, "name": name}
	if opts.Delay != nil {
		if *opts.Delay < 0 || *opts.Delay > maxScheduleDelay {
			return ScheduleSetResult{}, fmt.Errorf("%w: delay must be between 0 and 30 days", ErrInvalidRequest)
		}
		data["delaySeconds"] = opts.Delay.Seconds()
	} else if opts.At.IsZero() || opts.At.UnixMilli() < 0 {
		return ScheduleSetResult{}, fmt.Errorf("%w: invalid schedule timestamp", ErrInvalidRequest)
	} else {
		data["at"] = opts.At.UnixMilli()
	}
	if opts.AtCap != "" && opts.AtCap != AtCapSkip && opts.AtCap != AtCapWait {
		return ScheduleSetResult{}, fmt.Errorf("%w: invalid atCap", ErrInvalidRequest)
	}
	if opts.AtCap != "" {
		data["atCap"] = opts.AtCap
	}
	if opts.FromFire != "" {
		data["fromFire"] = opts.FromFire
	}
	if opts.IfIdle {
		data["ifIdle"] = true
	}
	r, err := s.sm.request(ctx, Object{"type": "schedule.set", "data": data}, requestTimeout)
	if err != nil {
		return ScheduleSetResult{}, err
	}
	armed, _ := r["armed"].(bool)
	return ScheduleSetResult{str(r, "taskId"), scheduleTime(r["nextFireAt"]), armed, mediaInt(r["seq"])}, nil
}

// Cancel deletes a timer task (armed or idle), retrying transient REMOTE_ERROR responses.
func (s *Scheduler) Cancel(ctx context.Context, name, subscriberID string) (bool, error) {
	if !validTaskKey(name, subscriberID) {
		return false, ErrInvalidRequest
	}
	frame := Object{"type": "schedule.cancel", "data": Object{"subscriber": subscriberID, "name": name}}
	for attempt := 0; ; attempt++ {
		r, err := s.sm.request(ctx, frame, requestTimeout)
		if err == nil {
			deleted, _ := r["deleted"].(bool)
			return deleted, nil
		}
		if !errors.Is(err, ErrRemote) || attempt >= len(cancelRetryDelays) {
			return false, err
		}
		if err := sleepOrCancel(ctx, nil, cancelRetryDelays[attempt]); err != nil {
			return false, err
		}
	}
}
func sleepOrCancel(ctx context.Context, stop <-chan struct{}, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-stop:
		return ErrTransport
	case <-t.C:
		return nil
	}
}
func validTaskKey(name, subscriberID string) bool {
	if optional(subscriberID) == "" || len(name) == 0 || len(name) > 64 {
		return false
	}
	for i := range len(name) {
		if b := name[i]; !((b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '.' || b == '_' || b == '-') {
			return false
		}
	}
	return true
}
func validCron(cron string) bool {
	if cron == "" || len(cron) > 200 {
		return false
	}
	switch cron {
	case "@yearly", "@annually", "@monthly", "@weekly", "@daily", "@midnight", "@hourly":
		return true
	}
	n := len(strings.Fields(cron))
	return n == 5 || n == 6
}
func scheduleTime(v any) time.Time {
	if ms := mediaInt(v); v != nil && ms > 0 {
		return time.UnixMilli(ms).UTC()
	}
	return time.Time{}
}
func (sm *SessionManager) scheduleDeclareLocked(r *managerRun, l *smLink, resetOwner bool) {
	if resetOwner {
		sm.schedule.owner = nil
		sm.schedule.ownerFrame = nil
		sm.schedule.roleFrame = sm.framesIn.Load()
	}
	if sm.schedule.declareCancel != nil {
		sm.schedule.declareCancel()
		sm.schedule.declareCancel = nil
	}
	if !sm.started || l == nil || len(sm.schedule.tasks) == 0 {
		return
	}
	entries := make([]Object, 0, len(sm.schedule.order))
	for _, k := range sm.schedule.order {
		entries = append(entries, sm.schedule.tasks[k].entry)
	}
	ctx, cancel := context.WithCancel(r.ctx)
	sm.schedule.declareCancel = cancel
	go sm.runDeclare(ctx, r, l, entries)
}
func (sm *SessionManager) runDeclare(ctx context.Context, r *managerRun, l *smLink, entries []Object) {
	for attempt := 0; ; attempt++ {
		var frameNo uint64
		content, err := l.requestWithFrame(ctx, Object{"type": "schedule.declare", "data": Object{"tasks": entries}}, declareTimeout, &frameNo)
		if err == nil {
			sm.mu.Lock()
			if sm.link != l || r.ctx.Err() != nil || frameNo < sm.schedule.roleFrame {
				sm.mu.Unlock()
				return
			}
			sm.schedule.roleFrame = max(sm.schedule.roleFrame, frameNo)
			if sm.schedule.owner == nil {
				sm.schedule.owner = make(map[scheduleKey]bool)
			}
			if sm.schedule.ownerFrame == nil {
				sm.schedule.ownerFrame = make(map[scheduleKey]uint64)
			}
			newlyOwned := make(map[scheduleKey]bool)
			for _, t := range objects(content["tasks"]) {
				k := scheduleKey{str(t, "subscriber"), str(t, "name")}
				if frameNo < sm.schedule.ownerFrame[k] {
					continue
				}
				sm.schedule.ownerFrame[k] = frameNo
				if owned, ok := t["owner"].(bool); !ok || owned {
					sm.schedule.owner[k] = true
					newlyOwned[k] = true
				} else {
					delete(sm.schedule.owner, k)
				}
			}
			var keys []scheduleKey
			for _, k := range sm.schedule.order {
				if newlyOwned[k] && sm.schedule.tasks[k].initialDelay != nil {
					keys = append(keys, k)
				}
			}
			sm.mu.Unlock()
			sm.ensureInitialDelays(ctx, l, keys)
			return
		}
		if ctx.Err() != nil || r.ctx.Err() != nil || errors.Is(err, ErrTransport) {
			return
		}
		if errors.Is(err, ErrRequestTimeout) || errors.Is(err, ErrRemote) || errors.Is(err, context.DeadlineExceeded) {
			wait := declareRetryDelays[min(attempt, len(declareRetryDelays)-1)]
			sm.config.Logger.Warn("schedule.declare failed; retrying", "error", err, "retryIn", wait)
			if sleepOrCancel(ctx, l.done, wait) != nil {
				return
			}
			continue
		}
		var se *SDKError
		if errors.As(err, &se) {
			sm.config.Logger.Error("schedule.declare refused; disconnecting", "error", err)
			sm.failRun(r, err)
			return
		}
		return
	}
}
func (sm *SessionManager) ensureInitialDelays(ctx context.Context, l *smLink, keys []scheduleKey) {
	for _, k := range keys {
		sm.mu.Lock()
		d := sm.schedule.tasks[k].initialDelay
		sm.mu.Unlock()
		if d == nil {
			continue
		}
		if _, err := l.request(ctx, Object{"type": "schedule.set", "data": Object{"subscriber": k.sub, "name": k.name, "delaySeconds": d.Seconds(), "ifIdle": true}}, requestTimeout); err != nil {
			if ctx.Err() != nil || errors.Is(err, ErrTransport) {
				return
			}
			sm.config.Logger.Warn("initial delay for timer task failed", "name", k.name, "subscriber", k.sub, "error", err)
		}
	}
}
func (sm *SessionManager) firstSeenScheduleIDLocked(id string) bool {
	if _, exists := sm.schedule.seen[id]; exists {
		return false
	}
	if sm.schedule.seen == nil {
		sm.schedule.seen = make(map[string]struct{})
	}
	if old := sm.schedule.seenRing[sm.schedule.seenIdx]; old != "" {
		delete(sm.schedule.seen, old)
	}
	sm.schedule.seenRing[sm.schedule.seenIdx] = id
	sm.schedule.seenIdx = (sm.schedule.seenIdx + 1) % maxSeenScheduleIDs
	sm.schedule.seen[id] = struct{}{}
	return true
}
func (sm *SessionManager) spawnScheduleTaskLocked(r *managerRun, fn func(context.Context)) {
	st := &scheduleTaskHandle{done: make(chan struct{}), disconnecting: make(chan struct{})}
	r.scheduleTasks[st] = struct{}{}
	hctx, cancel := context.WithCancel(context.WithValue(context.WithoutCancel(r.ctx), scheduleContextKey{}, st))
	stop := context.AfterFunc(r.ctx, func() {
		sm.mu.Lock()
		keep := st.finishAfterShutdown
		sm.mu.Unlock()
		if !keep {
			cancel()
		}
	})
	go func() {
		defer func() {
			stop()
			cancel()
			sm.mu.Lock()
			delete(r.scheduleTasks, st)
			close(st.done)
			sm.retireRunLocked(r)
			sm.mu.Unlock()
		}()
		fn(hctx)
	}()
}
func (sm *SessionManager) dispatchScheduleFireLocked(e push) {
	f, id := e.f, str(e.f, "id")
	if !sm.firstSeenScheduleIDLocked(id) {
		return
	}
	sub, name := str(f, "subscriber"), str(f, "name")
	task, ok := sm.schedule.tasks[scheduleKey{sub, name}]
	if !ok {
		sm.config.Logger.Warn("schedule.fire for unknown task", "name", name, "subscriber", sub)
		return
	}
	participant, taskID := str(f, "participant"), str(f, "taskId")
	if taskID == "" {
		taskID = participant
	}
	fire := ScheduleFire{id, taskID, str(f, "kind"), sub, name, optional(str(f, "sessionId")), mediaInt(f["seq"]), scheduleTime(f["scheduledAt"]), scheduleTime(f["firedAt"]), Address{NetworkSchedule, participant}}
	sm.spawnScheduleTaskLocked(e.r, func(ctx context.Context) {
		if !task.timer {
			_ = runHandler(sm.config.Logger, "scheduled task", "fireId", fire.ID, func() error { return task.cronHandler(ctx, fire) })
			return
		}
		var delay *time.Duration
		if err := runHandler(sm.config.Logger, "timer task", "fireId", fire.ID, func() error { var err error; delay, err = task.timerHandler(ctx, fire); return err }); err != nil || delay == nil || ctx.Err() != nil || e.r.ctx.Err() != nil {
			return
		}
		if *delay < 0 || *delay > maxScheduleDelay {
			sm.config.Logger.Error("timer task returned invalid delay; leaving idle", "name", fire.Name, "fireId", fire.ID)
			return
		}
		if _, err := sm.request(ctx, Object{"type": "schedule.set", "data": Object{"subscriber": fire.SubscriberID, "name": fire.Name, "delaySeconds": delay.Seconds(), "fromFire": fire.ID}}, requestTimeout); err != nil {
			if se := new(*SDKError); errors.As(err, se) && (*se).Code == CodeInvalidRequest && str(object((*se).Detail), "reason") == "stale_fire" {
				sm.config.Logger.Info("timer task re-arm was stale_fire; a newer run re-arms", "name", fire.Name, "fireId", fire.ID)
				return
			}
			sm.config.Logger.Error("timer task re-arm failed; leaving idle", "name", fire.Name, "fireId", fire.ID, "error", err)
		}
	})
}
func (sm *SessionManager) dispatchScheduleNoticeLocked(e push) {
	f, kind := e.f, str(e.f, "notice")
	if kind == "owner" {
		key := scheduleKey{str(f, "subscriber"), str(f, "name")}
		task, ok := sm.schedule.tasks[key]
		if !ok || e.frameNo < sm.schedule.roleFrame || e.frameNo < sm.schedule.ownerFrame[key] {
			return
		}
		if sm.schedule.ownerFrame == nil {
			sm.schedule.ownerFrame = make(map[scheduleKey]uint64)
		}
		sm.schedule.ownerFrame[key] = e.frameNo
		owned, _ := f["owner"].(bool)
		sm.config.Logger.Info("schedule task owner updated", "name", key.name, "subscriber", key.sub, "owner", owned)
		if !owned {
			delete(sm.schedule.owner, key)
			return
		}
		if sm.schedule.owner == nil {
			sm.schedule.owner = make(map[scheduleKey]bool)
		}
		sm.schedule.owner[key] = true
		if task.initialDelay != nil && sm.link != nil {
			l := sm.link
			sm.spawnScheduleTaskLocked(e.r, func(ctx context.Context) { sm.ensureInitialDelays(ctx, l, []scheduleKey{key}) })
		}
		return
	}
	if id := str(f, "id"); kind != "missed" || !sm.firstSeenScheduleIDLocked(id) {
		return
	}
	notice := ScheduleNotice{str(f, "id"), kind, str(f, "taskId"), str(f, "kind"), str(f, "subscriber"), str(f, "name"), str(f, "fireId"), str(f, "reason"), mediaInt(f["seq"]), scheduleTime(f["scheduledAt"])}
	handlers := append([]ScheduleNoticeHandler(nil), sm.schedule.notices...)
	if len(handlers) == 0 {
		sm.config.Logger.Warn("schedule notice received with no handler", "name", notice.Name, "fireId", notice.FireID, "reason", notice.Reason)
		return
	}
	for _, h := range handlers {
		sm.spawnScheduleTaskLocked(e.r, func(ctx context.Context) {
			_ = runHandler(sm.config.Logger, "schedule notice", "noticeId", notice.ID, func() error { return h(ctx, notice) })
		})
	}
}
