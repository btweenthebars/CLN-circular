package parallel

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/elementsproject/glightning/jrpc2"
)

func resetRuns(t *testing.T) {
	runs.Lock()
	runs.list = nil
	runs.Unlock()
	saved := now
	t.Cleanup(func() { now = saved; runs.Lock(); runs.list = nil; runs.Unlock() })
}

func TestRunsKeepTheResultForALaterCaller(t *testing.T) {
	resetRuns(t)
	clock := time.Unix(1000, 0)
	now = func() time.Time { return clock }
	a := startRun("pull", "1x1x1", 500000, 800)
	b := startRun("push", "2x1x1", 100000, 300)
	got := listRuns("")
	if len(got) != 2 || got[0].Target != "2x1x1" || got[1].Status != "running" || got[1].Started != 1000 {
		t.Fatalf("newest first, running: %+v", got)
	}
	clock = time.Unix(1300, 0)
	res := &Result{RebalanceTarget: 500000, RebalancedAmount: 200000}
	endRun(a, res, nil)
	endRun(b, nil, errors.New("no candidates"))
	got = listRuns("1x1x1")
	if len(got) != 1 || got[0].Status != "done" || got[0].Ended != 1300 || got[0].Result.(*Result).RebalancedAmount != 200000 {
		t.Fatalf("its result: %+v", got)
	}
	if got := listRuns("2x1x1"); got[0].Status != "failed" || got[0].Error != "no candidates" || got[0].Result != nil {
		t.Fatalf("a failed run: %+v", got)
	}
	if got := listRuns("9x1x1"); len(got) != 0 {
		t.Fatalf("another channel: %+v", got)
	}
}

func TestRunsKeepTheLastFinished(t *testing.T) {
	resetRuns(t)
	running := startRun("pull", "0x1x1", 1, 1)
	for i := 0; i < RUNS_KEPT+5; i++ {
		endRun(startRun("pull", "1x1x1", uint64(i), 1), &Result{}, nil)
	}
	got := listRuns("")
	if len(got) != RUNS_KEPT+1 {
		t.Fatalf("%d kept, want the last %d finished and the running one", len(got), RUNS_KEPT)
	}
	if got[0].Amount != RUNS_KEPT+4 || got[RUNS_KEPT-1].Amount != 5 || got[RUNS_KEPT] != *running {
		t.Fatalf("the newest finished, the running one kept: %+v", got)
	}
}

func TestResultsCmd(t *testing.T) {
	resetRuns(t)
	endRun(startRun("pull", "1x1x1", 1, 1), &Result{}, nil)
	startRun("pull", "2x1x1", 1, 1)
	res, err := (&ResultsCmd{Target: "2x1x1"}).Call()
	if err != nil || len(res.(*ResultsCmd).Runs) != 1 || res.(*ResultsCmd).Runs[0].Status != "running" {
		t.Fatalf("%v %+v", err, res)
	}
	if (&ResultsCmd{}).Name() != "circular-results" {
		t.Fatal("name")
	}
}

// runCall: a panic in the run becomes the call's error, halts the splits out
// (they would go on paying unseen) and ends the run as failed (a measure no
// longer waits for it); a panic in prepare starts no run; without a panic
// the run ends with its own result, nothing halted.
func TestAPanicEndsItsRun(t *testing.T) {
	resetRuns(t)
	halted := 0
	halt := func() { halted++ }
	start := func() *Run { return startRun("pull", "1x1x1", 100, 10) }
	res, err := runCall("RebalancePull", func() error { return nil }, start, func() (jrpc2.Result, error) {
		var m map[string]int
		m["x"] = 1 // a nil map: panics
		return &Result{}, nil
	}, halt)
	if res != nil || err == nil || !strings.Contains(err.Error(), "RebalancePull: internal error") ||
		!strings.Contains(err.Error(), "what it had paid stands") || !strings.Contains(err.Error(), "splits out were halted") {
		t.Fatalf("the panic is the error: %v %v", res, err)
	}
	if halted != 1 {
		t.Fatalf("the splits out halted once, got %d", halted)
	}
	got := listRuns("1x1x1")
	if len(got) != 1 || got[0].Status != "failed" || !strings.Contains(got[0].Error, "internal error") || got[0].Ended == 0 {
		t.Fatalf("the run ended as failed: %+v", got)
	}
	if r := runningRun(); r != nil {
		t.Fatalf("nothing running for a measure to wait for: %+v", r)
	}

	resetRuns(t)
	started := false
	_, err = runCall("RebalancePush", func() error { panic("in prepare") },
		func() *Run { started = true; return start() }, func() (jrpc2.Result, error) { return nil, nil }, halt)
	if err == nil || started || len(listRuns("")) != 0 || halted != 1 {
		t.Fatalf("a panic in prepare starts no run, halts nothing: %v %v %+v %d", err, started, listRuns(""), halted)
	}
	_, err = runCall("RebalancePush", func() error { return errors.New("no candidates") }, start,
		func() (jrpc2.Result, error) { return nil, nil }, halt)
	if err == nil || err.Error() != "no candidates" || len(listRuns("")) != 0 {
		t.Fatalf("prepare's error, no run: %v %+v", err, listRuns(""))
	}

	want := &Result{RebalanceTarget: 100}
	res, err = runCall("RebalancePull", func() error { return nil }, start, func() (jrpc2.Result, error) { return want, nil }, halt)
	if err != nil || res != want || listRuns("")[0].Status != "done" || listRuns("")[0].Result != want {
		t.Fatalf("no panic: the run's own result: %v %v %+v", res, err, listRuns(""))
	}
	_, err = runCall("RebalancePull", func() error { return nil }, start,
		func() (jrpc2.Result, error) { return nil, errors.New("short") }, halt)
	if err == nil || err.Error() != "short" || listRuns("")[0].Status != "failed" || listRuns("")[0].Error != "short" {
		t.Fatalf("the run's own error: %v %+v", err, listRuns(""))
	}
	if halted != 1 {
		t.Fatalf("nothing halted without a panic: %d", halted)
	}
}
