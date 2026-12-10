package parallel

import (
	"circular/util"
	"fmt"
	"sync"
	"time"

	"github.com/elementsproject/glightning/jrpc2"
)

// RUNS_KEPT is how many finished runs circular-results keeps (in memory:
// a plugin restart forgets them)
const RUNS_KEPT = 20

// Run is one circular-pull or circular-push call, from when it fires its
// first split to its result. A caller that lost its connection meanwhile (a
// lightning-cli killed with its parent) can read the result here.
type Run struct {
	Kind    string `json:"kind"`   // pull / push
	Target  string `json:"target"` // inscid / outscid
	Amount  uint64 `json:"amount"` // sats asked for
	MaxPPM  uint64 `json:"maxppm"`
	Started int64  `json:"started"` // unix seconds
	Ended   int64  `json:"ended,omitempty"`
	Status  string `json:"status"` // running / done / failed
	// ProbeOnly: the run pays nothing (probeonly=true)
	ProbeOnly bool   `json:"probe_only,omitempty"`
	Error     string `json:"error,omitempty"`
	// Result is what the call returned (circular-pull's result)
	Result jrpc2.Result `json:"result,omitempty"`
}

var runs struct {
	sync.Mutex
	list []*Run // oldest first: the running ones and the last RUNS_KEPT finished
}

var now = func() time.Time { return time.Now() }

// startRun notes a run that is starting.
func startRun(kind, target string, amount, maxPPM uint64) *Run {
	r := &Run{Kind: kind, Target: target, Amount: amount, MaxPPM: maxPPM, Started: now().Unix(), Status: "running"}
	runs.Lock()
	runs.list = append(runs.list, r)
	runs.Unlock()
	return r
}

// probeOnlyRun marks a run that pays nothing.
func probeOnlyRun(r *Run, on bool) {
	runs.Lock()
	r.ProbeOnly = on
	runs.Unlock()
}

// endRun notes its result, and keeps only the last RUNS_KEPT finished runs.
func endRun(r *Run, res jrpc2.Result, err error) {
	runs.Lock()
	defer runs.Unlock()
	r.Ended = now().Unix()
	if err != nil {
		r.Status, r.Error = "failed", err.Error()
	} else {
		r.Status, r.Result = "done", res
	}
	finished := 0
	for _, x := range runs.list {
		if x.Status != "running" {
			finished++
		}
	}
	kept := runs.list[:0]
	for _, x := range runs.list {
		if x.Status != "running" && finished > RUNS_KEPT {
			finished--
			continue
		}
		kept = append(kept, x)
	}
	runs.list = kept
}

// runCall is a pull's or push's Call: prepare (the parameters, the
// candidates), then the run, noted from start (startRun) to its result
// (endRun). A panic becomes the call's error (util.Recover), and a run it
// cut short ends as failed: otherwise it would stay "running" in
// circular-results, and every measure would wait for it until a restart.
// Its splits out are halted first (they stop before their next payment;
// one paying now may still finish): they would go on paying with nothing
// to count it. They are not waited for: the panic may have left the run's
// own count of them half done.
func runCall(method string, prepare func() error, start func() *Run,
	run func() (jrpc2.Result, error), halt func()) (res jrpc2.Result, err error) {
	var cur *Run
	defer func() { // deferred first: runs after util.Recover has set err
		if cur != nil {
			halt()
			err = fmt.Errorf("%w; its splits out were halted before their next payment", err)
			endRun(cur, nil, err)
		}
	}()
	defer util.Recover(method, &err)
	if err := prepare(); err != nil {
		return nil, err
	}
	cur = start()
	out, werr := run()
	endRun(cur, out, werr)
	cur = nil
	return out, werr
}

// ResultsCmd is circular-results: the runs circular knows, newest first;
// target: only that channel's.
type ResultsCmd struct {
	Target string `json:"target,omitempty"`
	Runs   []Run  `json:"runs"`
}

func (c *ResultsCmd) Name() string {
	return "circular-results"
}

func (c *ResultsCmd) New() interface{} {
	return &ResultsCmd{}
}

func (c *ResultsCmd) Call() (res jrpc2.Result, err error) {
	defer util.Recover("ResultsCmd", &err)
	return &ResultsCmd{Target: c.Target, Runs: listRuns(c.Target)}, nil
}

func listRuns(target string) []Run {
	runs.Lock()
	defer runs.Unlock()
	out := []Run{}
	for i := len(runs.list) - 1; i >= 0; i-- {
		if target == "" || runs.list[i].Target == target {
			out = append(out, *runs.list[i])
		}
	}
	return out
}
