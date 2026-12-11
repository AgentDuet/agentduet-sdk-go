package agentduet

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestScheduleValidation(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	nop := func(context.Context, ScheduleFire) error { return nil }
	tnop := func(context.Context, ScheduleFire) (*time.Duration, error) { return nil, nil }
	neg, d, now := -time.Second, time.Second, time.Now().UTC()
	for _, err := range []error{
		f.sm.OnScheduled("bad name", "ba", "@daily", ScheduledOptions{}, nop),
		f.sm.OnScheduled("ok", "ba", "bad cron", ScheduledOptions{}, nop),
		f.sm.OnScheduled("ok", "ba", "@daily", ScheduledOptions{Timezone: "Mars/Olympus"}, nop),
		f.sm.OnTimer("t", "ba", TimerOptions{InitialDelay: &neg}, tnop),
	} {
		if !errors.Is(err, ErrInvalidRequest) {
			t.Fatal(err)
		}
	}
	if err := f.sm.OnScheduled("ok", "ba", "@daily", ScheduledOptions{}, nop); err != nil {
		t.Fatal(err)
	}
	if err := f.sm.OnTimer("ok", "ba", TimerOptions{}, tnop); !errors.Is(err, ErrInvalidRequest) {
		t.Fatal("allowed duplicate task")
	}
	for _, opts := range []ScheduleSetOptions{{}, {Delay: &d, At: &now}, {Delay: &neg}} {
		if _, err := f.sm.Schedule().Set(f.ctx, "t", "ba", opts); !errors.Is(err, ErrInvalidRequest) {
			t.Fatal(opts, err)
		}
	}
}

func TestScheduleLifecycleFireNoticeAndOwner(t *testing.T) {
	oldDeclTimeout, oldDeclRetry, oldCancelRetry := declareTimeout, declareRetryDelays, cancelRetryDelays
	declareTimeout, declareRetryDelays, cancelRetryDelays = 200*time.Millisecond, []time.Duration{5 * time.Millisecond}, []time.Duration{5 * time.Millisecond}
	t.Cleanup(func() {
		declareTimeout, declareRetryDelays, cancelRetryDelays = oldDeclTimeout, oldDeclRetry, oldCancelRetry
	})
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	cronFires, timerFires, notices := make(chan ScheduleFire, 4), make(chan ScheduleFire, 4), make(chan ScheduleNotice, 4)
	releaseCron, releaseTimer := make(chan struct{}), make(chan struct{})
	initDelay, nextDelay := 30*time.Second, 60*time.Second
	if err := f.sm.OnScheduled("daily", "ba", "0 9 * * MON-FRI", ScheduledOptions{Timezone: "UTC", AtCap: AtCapWait}, func(ctx context.Context, fire ScheduleFire) error {
		cronFires <- fire
		<-releaseCron
		_, err := f.sm.OpenSession(ctx, NewSessionID(), fire.SubscriberID, &fire.FromAddress)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.sm.OnTimer("poll", "ba", TimerOptions{InitialDelay: &initDelay}, func(_ context.Context, fire ScheduleFire) (*time.Duration, error) {
		timerFires <- fire
		<-releaseTimer
		if fire.Seq == 1 {
			return &nextDelay, nil
		}
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	f.sm.OnScheduleNotice(func(_ context.Context, n ScheduleNotice) error { notices <- n; return nil })
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	decl := p.read(t, "schedule.declare")
	if tasks := objects(object(decl["data"])["tasks"]); len(tasks) != 2 || str(tasks[0], "name") != "daily" || str(tasks[1], "kind") != "timer" {
		t.Fatal(decl)
	}
	p.reply(t, decl, nil, "REMOTE_ERROR")
	p.reply(t, p.read(t, "schedule.declare"), Object{"tasks": []Object{{"subscriber": "ba", "name": "daily", "taskId": "t1", "owner": true}, {"subscriber": "ba", "name": "poll", "taskId": "t2", "owner": false}}}, "")
	noFrame(t, p) // owner:false must not send initial delay
	p.send(t, Object{"type": "schedule.notice", "notice": "owner", "taskId": "t2", "kind": "timer", "subscriber": "ba", "name": "poll", "owner": true})
	if initSet := p.read(t, "schedule.set"); object(initSet["data"])["name"] != "poll" || integer(object(initSet["data"])["delaySeconds"]) != 30 || object(initSet["data"])["ifIdle"] != true {
		t.Fatal(initSet)
	} else {
		p.reply(t, initSet, Object{"taskId": "t2", "nextFireAt": 1763100000000, "armed": true, "seq": 0}, "")
	}
	fireFrame := Object{"type": "schedule.fire", "id": "t1:1", "taskId": "t1", "seq": 1, "kind": "cron", "channel": "SCHEDULE", "subscriber": "ba", "participant": "t1", "name": "daily", "scheduledAt": 1763100000000, "firedAt": 1763100000100}
	p.send(t, fireFrame)
	if str(object(p.read(t, "schedule.ack")["data"]), "id") != "t1:1" {
		t.Fatal("missing ack")
	}
	close(releaseCron)
	if open := p.read(t, "session.open"); open["channel"] != "SCHEDULE" || open["participant"] != "t1" {
		t.Fatal(open)
	} else {
		p.reply(t, open, nil, "")
	}
	if got := receive(t, cronFires); got.FromAddress != (Address{NetworkSchedule, "t1"}) || got.Seq != 1 {
		t.Fatal(got)
	}
	p.send(t, fireFrame)
	if str(object(p.read(t, "schedule.ack")["data"]), "id") != "t1:1" {
		t.Fatal("missing repeat ack")
	}
	noFrame(t, p)
	p.send(t, Object{"type": "schedule.fire", "id": "t2:1", "taskId": "t2", "seq": 1, "kind": "timer", "channel": "SCHEDULE", "subscriber": "ba", "participant": "t2", "name": "poll", "scheduledAt": 1763100000000, "firedAt": 1763100000100})
	p.read(t, "schedule.ack")
	receive(t, timerFires)
	close(releaseTimer)
	if rearm := p.read(t, "schedule.set"); object(rearm["data"])["fromFire"] != "t2:1" || integer(object(rearm["data"])["delaySeconds"]) != 60 {
		t.Fatal(rearm)
	} else {
		p.send(t, Object{"type": "response", "reqId": rearm["reqId"], "ok": false, "errorCode": "INVALID_REQUEST", "errorContent": Object{"reason": "stale_fire", "seq": 2}})
	}
	p.send(t, Object{"type": "schedule.notice", "notice": "future_kind", "id": "n0", "taskId": "t2", "subscriber": "ba", "name": "poll"})
	p.send(t, Object{"type": "schedule.notice", "notice": "missed", "id": "t2:2:missed", "taskId": "t2", "kind": "timer", "subscriber": "ba", "name": "poll", "fireId": "t2:2", "seq": 2, "reason": "no_declarer"})
	if n := receive(t, notices); n.Reason != "no_declarer" || !n.ScheduledAt.IsZero() || n.FireID != "t2:2" {
		t.Fatal(n)
	}
	at := time.UnixMilli(1763200000000).UTC()
	setCh := async(func() (ScheduleSetResult, error) {
		return f.sm.Schedule().Set(f.ctx, "poll", "ba", ScheduleSetOptions{At: &at, AtCap: AtCapSkip})
	})
	if setReq := p.read(t, "schedule.set"); integer(object(setReq["data"])["at"]) != 1763200000000 || str(object(setReq["data"]), "atCap") != "SKIP" {
		t.Fatal(setReq)
	} else {
		p.reply(t, setReq, Object{"taskId": "t2", "nextFireAt": 1763200000000, "armed": true, "seq": 2}, "")
	}
	if res := success(t, setCh); !res.Armed || res.TaskID != "t2" || !res.NextFireAt.Equal(at) {
		t.Fatal(res)
	}
	cancelCh := async(func() (bool, error) { return f.sm.Schedule().Cancel(f.ctx, "poll", "ba") })
	p.reply(t, p.read(t, "schedule.cancel"), nil, "REMOTE_ERROR")
	p.reply(t, p.read(t, "schedule.cancel"), Object{"deleted": true}, "")
	if !success(t, cancelCh) {
		t.Fatal("cancel returned false")
	}
}

func TestScheduleDeclareRefusalIsFatal(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	if err := f.sm.OnScheduled("bad", "ba", "@daily", ScheduledOptions{}, func(context.Context, ScheduleFire) error { return nil }); err != nil {
		t.Fatal(err)
	}
	runErr := make(chan error, 1)
	go func() { runErr <- f.sm.Run(f.ctx) }()
	p := receive(t, f.links)
	p.reply(t, p.read(t, "schedule.declare"), nil, "INVALID_REQUEST")
	if err := receive(t, runErr); !errors.Is(err, ErrInvalidRequest) || !errors.Is(f.sm.FatalError(), ErrInvalidRequest) {
		t.Fatalf("expected fatal declare refusal, got %v (fatal=%v)", err, f.sm.FatalError())
	}
}

func TestScheduleReconnectOwnerOrderTimeoutAndShutdown(t *testing.T) {
	oldDeclTimeout, oldDeclRetry := declareTimeout, declareRetryDelays
	declareTimeout, declareRetryDelays = 50*time.Millisecond, []time.Duration{5 * time.Millisecond}
	t.Cleanup(func() { declareTimeout, declareRetryDelays = oldDeclTimeout, oldDeclRetry })
	f := newFixture(t, nil, SessionManagerConfig{})
	f.sm.SetNextReconnectWindow(0)
	initDelay := 10 * time.Second
	negDelay := -time.Second
	var fireCalls atomic.Int32
	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	if err := f.sm.OnTimer("t", "ba", TimerOptions{InitialDelay: &initDelay}, func(ctx context.Context, fire ScheduleFire) (*time.Duration, error) {
		fireCalls.Add(1)
		switch fire.Seq {
		case 1:
			return nil, nil
		case 2:
			return nil, errors.New("boom")
		case 3:
			return &negDelay, nil
		case 4:
			close(entered)
			<-ctx.Done()
			close(canceled)
			<-release
			return nil, ctx.Err()
		}
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	p := f.connect(t)
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	// First declare times out (no reply) and retries on the same link.
	_ = p.read(t, "schedule.declare")
	decl2 := p.read(t, "schedule.declare")
	p.reply(t, decl2, Object{"tasks": []Object{{"subscriber": "ba", "name": "t", "taskId": "tid", "owner": false}}}, "")
	noFrame(t, p)
	// Returning nil, error, or negative delay leaves timer idle (no schedule.set).
	for seq := 1; seq <= 3; seq++ {
		id := "tid:" + string(rune('0'+seq))
		p.send(t, Object{"type": "schedule.fire", "id": id, "taskId": "tid", "seq": seq, "kind": "timer", "channel": "SCHEDULE", "subscriber": "ba", "participant": "tid", "name": "t"})
		p.read(t, "schedule.ack")
	}
	noFrame(t, p)
	// Reconnect resets ownership and re-declares; a stale owner notice (frameNo < roleFrame) is ignored,
	// and a newer owner:true notice arriving right behind a declare response is not clobbered.
	f.sm.SetNextReconnectWindow(0)
	p.conn.Close()
	p2 := receive(t, f.links)
	redecl := p2.read(t, "schedule.declare")
	p2.reply(t, redecl, Object{"tasks": []Object{{"subscriber": "ba", "name": "t", "taskId": "tid", "owner": false}}}, "")
	p2.send(t, Object{"type": "schedule.notice", "notice": "owner", "taskId": "tid", "kind": "timer", "subscriber": "ba", "name": "t", "owner": true})
	initSet := p2.read(t, "schedule.set")
	p2.reply(t, initSet, Object{"taskId": "tid", "nextFireAt": 1763100000000, "armed": true, "seq": 3}, "")
	// Stale owner notice with frameNo < roleFrame must not flip ownership back to false.
	f.sm.mu.Lock()
	f.sm.dispatchScheduleNoticeLocked(push{f: Object{"type": "schedule.notice", "notice": "owner", "subscriber": "ba", "name": "t", "owner": false}, frameNo: 1, r: f.sm.run})
	owned := f.sm.schedule.owner[scheduleKey{"ba", "t"}]
	f.sm.mu.Unlock()
	if !owned {
		t.Fatal("stale owner notice overwrote ownership")
	}
	// Shutdown cancels and waits for running scheduled handlers; a fire arriving after r.ctx is canceled is not acked.
	p2.send(t, Object{"type": "schedule.fire", "id": "tid:4", "taskId": "tid", "seq": 4, "kind": "timer", "channel": "SCHEDULE", "subscriber": "ba", "participant": "tid", "name": "t"})
	p2.read(t, "schedule.ack")
	<-entered
	f.sm.mu.Lock()
	f.sm.run.cancel()
	f.sm.mu.Unlock()
	<-canceled
	p2.send(t, Object{"type": "schedule.fire", "id": "tid:5", "taskId": "tid", "seq": 5, "kind": "timer", "channel": "SCHEDULE", "subscriber": "ba", "participant": "tid", "name": "t"})
	noFrame(t, p2)
	done := make(chan error, 1)
	go func() { done <- f.sm.Close() }()
	shortCtx, stop := context.WithTimeout(f.ctx, 10*time.Millisecond)
	defer stop()
	if err := f.sm.Shutdown(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown returned before scheduled handler exited: %v", err)
	}
	close(release)
	if err := receive(t, done); err != nil {
		t.Fatal(err)
	}
	if fireCalls.Load() != 4 {
		t.Fatalf("expected 4 timer fire calls, got %d", fireCalls.Load())
	}
}

func TestScheduleSeenRingEviction(t *testing.T) {
	sm, _ := NewSessionManager(SessionManagerConfig{APIKey: "k", ConnectorUUID: "c"})
	for i := range maxSeenScheduleIDs + 10 {
		id := NewSessionID()
		if !sm.firstSeenScheduleIDLocked(id) {
			t.Fatalf("fresh id %d marked duplicate", i)
		}
		if sm.firstSeenScheduleIDLocked(id) {
			t.Fatalf("repeat id %d not deduplicated", i)
		}
	}
	if len(sm.schedule.seen) != maxSeenScheduleIDs {
		t.Fatalf("seen map grew past cap: %d", len(sm.schedule.seen))
	}
}

func TestScheduleHandlerSelfShutdown(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	res := make(chan error, 1)
	if err := f.sm.OnScheduled("stop", "ba", "@daily", ScheduledOptions{}, func(ctx context.Context, _ ScheduleFire) error {
		err := f.sm.Shutdown(ctx)
		if err == nil {
			err = ctx.Err()
		}
		res <- err
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	p := f.connect(t)
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	p.reply(t, p.read(t, "schedule.declare"), Object{"tasks": []Object{{"subscriber": "ba", "name": "stop", "taskId": "s", "owner": true}}}, "")
	p.send(t, Object{"type": "schedule.fire", "id": "s:1", "taskId": "s", "seq": 1, "kind": "cron", "channel": "SCHEDULE", "subscriber": "ba", "participant": "s", "name": "stop"})
	if err := receive(t, res); err != nil {
		t.Fatalf("self-shutdown failed or canceled own handler: %v", err)
	}
}
