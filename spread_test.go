package spread_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	spread "github.com/kubernetes-pa/crossplane-startup-spread"
)

// counter stands in for the reconciler being wrapped, which is the thing that
// would talk to the external system.
type counter struct{ calls atomic.Int64 }

func (c *counter) Reconcile(context.Context, reconcile.Request) (reconcile.Result, error) {
	c.calls.Add(1)
	return reconcile.Result{}, nil
}

// fixedJitter makes a deferred request recognizable by its RequeueAfter.
func fixedJitter(window time.Duration) time.Duration { return window }

const testWindow = 30 * time.Minute

// newSpread wires a Reconciler over a cache holding objects, with the jitter
// pinned and the default predicate in play.
func newSpread(t *testing.T, opts spread.Options, objects ...client.Object) (*spread.Reconciler, *counter) {
	t.Helper()

	if opts.Window == 0 {
		opts.Window = testWindow
	}
	if opts.Jitter == nil {
		opts.Jitter = fixedJitter
	}
	inner := &counter{}
	return spread.New(inner, newCache(objects...), &Widget{}, opts), inner
}

func requestFor(o client.Object) reconcile.Request {
	return reconcile.Request{NamespacedName: client.ObjectKeyFromObject(o)}
}

// The point of the package: the initial List enqueues every object at once, and
// the first one through is told to come back later rather than reconciled.
func TestDefersFirstSight(t *testing.T) {
	t.Parallel()

	w := syncedWidget(1)
	s, inner := newSpread(t, spread.Options{}, w)

	res, err := s.Reconcile(context.Background(), requestFor(w))
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.RequeueAfter != testWindow {
		t.Errorf("RequeueAfter = %v, want %v", res.RequeueAfter, testWindow)
	}
	if got := inner.calls.Load(); got != 0 {
		t.Errorf("inner reconciles = %d, want 0", got)
	}

	// What the requeue comes back as. Deferring it again would leave the
	// resource circling the workqueue until the window closed, never reaching
	// the reconciler.
	res, err = s.Reconcile(context.Background(), requestFor(w))
	if err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Errorf("second RequeueAfter = %v, want 0", res.RequeueAfter)
	}
	if got := inner.calls.Load(); got != 1 {
		t.Errorf("inner reconciles = %d, want 1", got)
	}
}

// Everything the controller has not already done is work, and work does not
// wait a window because the process happens to have just started.
func TestPassesThroughUrgentWork(t *testing.T) {
	t.Parallel()

	deleting := syncedWidget(1)
	deleting.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	// The fake client refuses an object being deleted with nothing holding it,
	// which is also what keeps a real one around long enough to be reconciled.
	deleting.Finalizers = []string{"test.example/finalizer"}

	neverSynced := newWidget(1)

	specChanged := syncedWidget(1)
	specChanged.Generation = 2

	failing := newWidget(1)
	failing.SetConditions(xpCondition(xpv2.TypeSynced, corev1.ConditionFalse, 1))

	tests := []struct {
		name string
		obj  *Widget
		// absent leaves the object out of the cache, standing in for one
		// deleted between being enqueued and being dequeued.
		absent bool
	}{
		{name: "being deleted", obj: deleting},
		{name: "never synced", obj: neverSynced},
		{name: "spec changed since last sync", obj: specChanged},
		{name: "sync failing", obj: failing},
		{name: "gone from the cache", obj: syncedWidget(1), absent: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var s *spread.Reconciler
			var inner *counter
			if tt.absent {
				s, inner = newSpread(t, spread.Options{})
			} else {
				s, inner = newSpread(t, spread.Options{}, tt.obj)
			}

			res, err := s.Reconcile(context.Background(), requestFor(tt.obj))
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if res.RequeueAfter != 0 {
				t.Errorf("RequeueAfter = %v, want 0", res.RequeueAfter)
			}
			if got := inner.calls.Load(); got != 1 {
				t.Errorf("inner reconciles = %d, want 1", got)
			}
		})
	}
}

// A negative window is the off switch, so that a flag defaulting to it can ship
// this behind an opt-in.
func TestNegativeWindowDisables(t *testing.T) {
	t.Parallel()

	w := syncedWidget(1)
	s, inner := newSpread(t, spread.Options{Window: -1}, w)

	res, err := s.Reconcile(context.Background(), requestFor(w))
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Errorf("RequeueAfter = %v, want 0", res.RequeueAfter)
	}
	if got := inner.calls.Load(); got != 1 {
		t.Errorf("inner reconciles = %d, want 1", got)
	}
}

// The window has to open when reconciling starts, not when the wrapper is
// built: under leader election a standby is wired up and then waits, and a
// window measured from construction would already be over.
func TestWindowOpensOnFirstRequest(t *testing.T) {
	t.Parallel()

	w := syncedWidget(1)

	// A clock an hour past construction, held still. Measured from
	// construction the window would have closed; measured from the first
	// request it has only just opened.
	built := time.Now()
	now := built.Add(time.Hour)
	s, inner := newSpread(t, spread.Options{Now: func() time.Time { return now }}, w)

	res, err := s.Reconcile(context.Background(), requestFor(w))
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.RequeueAfter != testWindow {
		t.Errorf("RequeueAfter = %v, want %v", res.RequeueAfter, testWindow)
	}
	if got := inner.calls.Load(); got != 0 {
		t.Errorf("inner reconciles = %d, want 0", got)
	}
}

// Past the window this is meant to be inert, and to stop paying for the
// bookkeeping that made it work.
func TestWindowCloses(t *testing.T) {
	t.Parallel()

	first := syncedWidget(1)
	second := syncedWidget(1)
	second.Name = "second"

	var now atomic.Pointer[time.Time]
	start := time.Now()
	now.Store(&start)
	s, inner := newSpread(t, spread.Options{
		Now: func() time.Time { return *now.Load() },
	}, first, second)

	// Opens the window and takes the first object's deferral.
	if _, err := s.Reconcile(context.Background(), requestFor(first)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got := inner.calls.Load(); got != 0 {
		t.Fatalf("inner reconciles = %d, want 0", got)
	}

	past := start.Add(testWindow + time.Second)
	now.Store(&past)

	// An object never seen before, arriving after the window: no longer spread.
	res, err := s.Reconcile(context.Background(), requestFor(second))
	if err != nil {
		t.Fatalf("Reconcile after the window: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Errorf("RequeueAfter = %v, want 0", res.RequeueAfter)
	}
	if got := inner.calls.Load(); got != 1 {
		t.Errorf("inner reconciles = %d, want 1", got)
	}
}

// The initial List is handed to every worker at once, so the map deciding what
// has already been spread is written concurrently from the start.
func TestConcurrentFirstSight(t *testing.T) {
	t.Parallel()

	w := syncedWidget(1)
	s, inner := newSpread(t, spread.Options{}, w)

	const workers = 16
	var deferred atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			res, err := s.Reconcile(context.Background(), requestFor(w))
			if err == nil && res.RequeueAfter > 0 {
				deferred.Add(1)
			}
		}()
	}
	wg.Wait()

	if got := deferred.Load(); got != 1 {
		t.Errorf("deferred %d times, want exactly 1", got)
	}
	if got := inner.calls.Load(); got != workers-1 {
		t.Errorf("inner reconciles = %d, want %d", got, workers-1)
	}
}

// The hook is how a deferral reaches whatever metrics the caller already runs,
// so it has to fire for exactly the deferred requests.
func TestOnDefer(t *testing.T) {
	t.Parallel()

	deferrable := syncedWidget(1)
	urgent := newWidget(1)
	urgent.Name = "urgent"

	var mu sync.Mutex
	var seen []reconcile.Request
	s, _ := newSpread(t, spread.Options{
		OnDefer: func(req reconcile.Request, delay time.Duration) {
			if delay != testWindow {
				t.Errorf("OnDefer delay = %v, want %v", delay, testWindow)
			}
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, req)
		},
	}, deferrable, urgent)

	for _, o := range []client.Object{deferrable, urgent} {
		if _, err := s.Reconcile(context.Background(), requestFor(o)); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
	}

	if len(seen) != 1 || seen[0] != requestFor(deferrable) {
		t.Errorf("OnDefer saw %v, want [%v]", seen, requestFor(deferrable))
	}
}

// The delay has to land inside the window: a zero would defeat the spread, and
// anything at or past the window would push work beyond where the package stops
// looking.
func TestUniformJitter(t *testing.T) {
	t.Parallel()

	for _, w := range []time.Duration{0, -time.Minute} {
		if got := spread.UniformJitter(w); got != 0 {
			t.Errorf("UniformJitter(%v) = %v, want 0", w, got)
		}
	}

	lowest, highest := testWindow, time.Duration(0)
	for range 1000 {
		d := spread.UniformJitter(testWindow)
		if d < 0 || d >= testWindow {
			t.Fatalf("UniformJitter = %v, want [0, %v)", d, testWindow)
		}
		lowest, highest = min(lowest, d), max(highest, d)
	}
	// A constant would satisfy the bounds check above while spreading nothing.
	if got := highest - lowest; got < testWindow/2 {
		t.Errorf("1000 draws spanned only %v of a %v window", got, testWindow)
	}
}

// Compile-time proof that the wrapper is substitutable for what it wraps.
var _ reconcile.Reconciler = &spread.Reconciler{}
