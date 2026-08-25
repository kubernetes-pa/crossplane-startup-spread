// Package spread staggers a controller's first reconcile of each resource
// after the process starts, turning the burst that follows a restart into a
// trickle.
//
//	import spread "github.com/kubernetes-pa/crossplane-startup-spread"
//
// # The problem
//
// A controller-runtime controller holds no state across restarts. Whatever
// RequeueAfter a reconciler asked for lives in the workqueue, so a restart
// discards every pending poll, and the informer's initial List then enqueues
// every object at once — each one a full reconcile, and for a crossplane
// managed resource an Observe against the external system. A provider polling
// its resources once a day quietly polls all of them within seconds of every
// deploy, crash or eviction: the poll interval describes the steady state, the
// restart rate describes what the external system actually sees.
//
// Nothing upstream prevents this:
//
//   - managed.WithPollInterval and managed.WithPollJitterHook, like Flux's
//     fluxcd/pkg/runtime/jitter, spread the steady-state polls. Both are
//     requeue delays held in memory, and a restart is what throws them away.
//   - controller-runtime's priority queue, on by default since v0.20, stamps
//     handler.LowPriority on events from the initial List, so the sweep yields
//     to anything that has actually happened. That orders the work; it does not
//     reduce it — every request is still dequeued as fast as the workers will
//     take it.
//   - Rate limiters, ratelimiter.NewGlobal and MaxConcurrentReconciles, only
//     change how fast the burst drains. Draining it slower starves real events
//     behind a queue of speculative polls.
//
// # What this does
//
// Reconciler wraps another reconcile.Reconciler. The first time it sees a
// request, it returns a RequeueAfter drawn uniformly from a window instead of
// reconciling, provided the object can afford to wait. Objects that cannot are
// passed straight through.
//
// It does not skip work: every object is still reconciled under the code that
// just started, which is what makes a restart the way a fix reaches a whole
// fleet, and only the arrival times change. Nothing is persisted either — the
// state lives in memory and dies with the process, exactly like the requeue it
// stands in for. The alternative, a last-observed timestamp on the object,
// costs a write per object per poll, each of which comes back through the
// controller's own watch as another reconcile.
//
// # Usage
//
//	r := managed.NewReconciler(mgr, resource.ManagedKind(gvk),
//		managed.WithTypedExternalConnector(c),
//		managed.WithPollInterval(24*time.Hour),
//		managed.WithPollJitterHook(2*time.Hour),
//	)
//
//	return ctrl.NewControllerManagedBy(mgr).
//		For(&v1alpha1.Database{}).
//		Complete(spread.New(r, mgr.GetClient(), &v1alpha1.Database{}, spread.Options{
//			Window: 30 * time.Minute,
//		}))
//
// Place it outside any rate limiter rather than inside: spread.New wrapping
// ratelimiter.NewReconciler, not the reverse. crossplane-runtime's limiter
// answers a limited request with a RequeueAfter of its own without reaching the
// reconciler, so a burst arriving there first spends the whole token bucket on
// requests this package was about to defer anyway.
//
// # What waits, and what does not
//
// Options.Deferrable decides whether a resource has already had the work it is
// asking for, and only such a resource is made to wait. By default that means
// one whose Synced condition is True at the generation it still has.
//
// Everything else goes through at once, because everything else is work this
// process has not done: a resource that has never reconciled, one edited since
// it last synced, one failing and wanting its retry, one being deleted, and one
// that went missing from the cache between being enqueued and being dequeued.
//
// A second sighting is immediate too, whether it arrives as an edit, a watched
// dependency or a reconcile request. Only the first appearance of a request is
// spread, so anything that happens afterwards reaches the reconciler straight
// away, whether or not the deferral is still pending — which is what keeps a
// deferred resource responsive.
//
// SyncedAtCurrentGeneration is the default predicate; Always, All, Typed and
// the others cover the controllers it does not fit.
//
// # Window and cost
//
// The window opens when the first request arrives, not when New is called:
// under leader election a replica may be wired up long before it starts
// reconciling, and a window measured from construction would already have
// elapsed.
//
// It costs one map entry per resource seen and one cached read per request,
// both only until the window closes — after that the map is dropped and every
// request passes straight through.
package spread

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// DefaultWindow is the window Options uses when none is set.
//
// Thirty minutes is chosen against a poll interval measured in hours: long
// enough to flatten a restart, short enough that nothing is meaningfully
// staler for having waited. Size it against your own poll interval, not
// against the size of the burst.
const DefaultWindow = 30 * time.Minute

// Options configures a Reconciler. The zero value is usable: it spreads over
// DefaultWindow, defers resources a crossplane managed reconciler has recorded
// as synced at their current generation, and logs nothing.
type Options struct {
	// Window is how far a first reconcile may be pushed out. Zero selects
	// DefaultWindow; negative disables spreading entirely, so every request is
	// passed through — which makes a --startup-spread-window flag defaulting to
	// -1 a safe way to ship this behind an opt-in.
	Window time.Duration

	// Deferrable reports whether a resource's reconcile can wait. It is called
	// once per object, on the object as the cache holds it, and only for
	// objects that are not being deleted — a deletion is never deferred, since
	// a resource holding a finalizer is a namespace that will not go away.
	//
	// Nil selects SyncedAtCurrentGeneration. Say Always to defer everything
	// the deletion check allows.
	Deferrable func(obj client.Object) bool

	// OnDefer, if set, is called each time a request is deferred. A hook
	// rather than a metric, so it can feed whichever collector you already
	// run.
	OnDefer func(req reconcile.Request, delay time.Duration)

	// Log receives a V(1) line per deferred request. The zero Logger discards.
	Log logr.Logger

	// Jitter picks the delay, given the window. Nil selects UniformJitter.
	// Exists to be replaced in tests.
	Jitter func(window time.Duration) time.Duration

	// Now reads the clock. Nil selects time.Now. Exists to be replaced in
	// tests.
	Now func() time.Time
}

// Reconciler spreads the first reconcile of each resource over a window,
// passing everything else to the reconciler it wraps.
//
// Safe for concurrent use, which it has to be: the initial List is handed to
// every worker at once.
type Reconciler struct {
	inner      reconcile.Reconciler
	reader     client.Reader
	prototype  client.Object
	deferrable func(client.Object) bool
	onDefer    func(reconcile.Request, time.Duration)
	log        logr.Logger
	jitter     func(time.Duration) time.Duration
	now        func() time.Time

	window time.Duration

	mu sync.Mutex
	// deadline is when the window closes, set when the first request arrives
	// rather than at construction. Under leader election a replica may be
	// wired up long before it starts reconciling, and a window that had
	// already elapsed by then would spread nothing.
	deadline time.Time
	// seen holds the requests already spread. Nil once the window has closed.
	seen map[reconcile.Request]struct{}
}

// New wraps inner, spreading the first reconcile of each resource.
//
// reader must be the manager's cached client: a request costs one read of the
// object, and doing that against the API server would replace a burst of
// external calls with a burst of GETs. prototype is an empty instance of the
// kind being reconciled, deep-copied to hold each read; for a kubebuilder type
// that is &v1alpha1.YourKind{}.
func New(inner reconcile.Reconciler, reader client.Reader, prototype client.Object, opts Options) *Reconciler {
	r := &Reconciler{
		inner:      inner,
		reader:     reader,
		prototype:  prototype,
		deferrable: opts.Deferrable,
		onDefer:    opts.OnDefer,
		log:        opts.Log,
		jitter:     opts.Jitter,
		now:        opts.Now,
		window:     opts.Window,
		seen:       make(map[reconcile.Request]struct{}),
	}
	if r.deferrable == nil {
		r.deferrable = SyncedAtCurrentGeneration
	}
	if r.jitter == nil {
		r.jitter = UniformJitter
	}
	if r.now == nil {
		r.now = time.Now
	}
	if r.window == 0 {
		r.window = DefaultWindow
	}
	return r
}

// Reconcile passes req to the wrapped reconciler, unless this is the resource's
// first appearance in this process and it can afford to wait.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	if d := r.delay(ctx, req); d > 0 {
		r.log.V(1).Info("deferring first reconcile", "request", req, "delay", d)
		if r.onDefer != nil {
			r.onDefer(req, d)
		}
		return reconcile.Result{RequeueAfter: d}, nil
	}
	return r.inner.Reconcile(ctx, req)
}

// delay returns how long req should wait, or zero to let it through now.
func (r *Reconciler) delay(ctx context.Context, req reconcile.Request) time.Duration {
	if r.window < 0 {
		return 0
	}
	if !r.firstSight(req) {
		return 0
	}
	if !r.canWait(ctx, req) {
		return 0
	}
	return r.jitter(r.window)
}

// firstSight reports whether req has not been spread yet, recording it if so,
// and opens the window if this is the first request of all.
//
// A deferred request comes back inside the window and must not be deferred
// again, or it would circle the workqueue until the window closed without ever
// reaching the reconciler. The same bookkeeping is what keeps a deferred
// resource responsive: an edit, a watched dependency or a reconcile request all
// arrive as a second sighting and go straight through, whether or not the first
// is still pending.
//
// Once the window closes the map is dropped rather than consulted, since from
// then on every request passes anyway and keeping it would hold an entry for
// every resource the controller has ever been handed.
func (r *Reconciler) firstSight(req reconcile.Request) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.seen == nil {
		return false
	}

	now := r.now()
	if r.deadline.IsZero() {
		r.deadline = now.Add(r.window)
	}
	if !now.Before(r.deadline) {
		r.seen = nil
		return false
	}

	if _, ok := r.seen[req]; ok {
		return false
	}
	r.seen[req] = struct{}{}
	return true
}

// canWait reads the object and asks Deferrable about it. A resource that has
// gone missing between being enqueued and being dequeued is let through: the
// wrapped reconciler handles the not-found, and it is not this package's
// business to decide it did not need to.
func (r *Reconciler) canWait(ctx context.Context, req reconcile.Request) bool {
	obj, ok := r.prototype.DeepCopyObject().(client.Object)
	if !ok {
		return false
	}
	if err := r.reader.Get(ctx, req.NamespacedName, obj); err != nil {
		return false
	}
	if obj.GetDeletionTimestamp() != nil {
		return false
	}
	return r.deferrable(obj)
}

// UniformJitter picks a delay uniformly from [0, window). It is the default,
// and uses math/rand: this spreads load, it does not protect anything.
//
//nolint:gosec // G404: not a security decision.
func UniformJitter(window time.Duration) time.Duration {
	if window <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(window)))
}
