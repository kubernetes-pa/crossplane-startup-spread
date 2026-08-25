package spread_test

import (
	"context"
	"fmt"
	"time"

	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	spread "github.com/kubernetes-pa/crossplane-startup-spread"
)

// observer stands in for the reconciler being wrapped. For a crossplane
// provider that is managed.NewReconciler, and reaching it means an Observe
// against the external system.
type observer struct{}

func (observer) Reconcile(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
	fmt.Println("observed", req.Name)
	return reconcile.Result{}, nil
}

// exampleWidget is a resource the controller synced before it went down, which
// is the one shape the default predicate agrees to defer.
func exampleWidget(name string) *Widget {
	w := &Widget{Name: name, Namespace: "default", Generation: 1}
	w.SetConditions(xpCondition(xpv2.TypeSynced, corev1.ConditionTrue, 1))
	return w
}

// staged is UniformJitter with the randomness taken out, so the example's
// output is reproducible. A real Reconciler leaves Options.Jitter nil.
func staged() func(time.Duration) time.Duration {
	var nth int
	return func(window time.Duration) time.Duration {
		nth++
		return time.Duration(nth) * window / 4
	}
}

// The informer's initial List hands the controller every object at once. The
// three that are already synced are told to come back at spread-out times; the
// one this process has never reconciled is not made to wait for work that has
// not been done.
func Example() {
	a, b, c := exampleWidget("db-a"), exampleWidget("db-b"), exampleWidget("db-c")
	fresh := &Widget{Name: "db-new", Namespace: "default", Generation: 1}

	// newCache stands in for mgr.GetClient(); the reader must be cached, since
	// a request costs one read of the object.
	r := spread.New(observer{}, newCache(a, b, c, fresh), &Widget{}, spread.Options{
		Window: time.Hour,
		Jitter: staged(),
	})

	for _, w := range []*Widget{a, b, c, fresh} {
		res, err := r.Reconcile(context.Background(), requestFor(w))
		if err != nil {
			panic(err)
		}
		if res.RequeueAfter > 0 {
			fmt.Printf("%s deferred by %v\n", w.Name, res.RequeueAfter)
		}
	}

	// Output:
	// db-a deferred by 15m0s
	// db-b deferred by 30m0s
	// db-c deferred by 45m0s
	// observed db-new
}

// A predicate written against the concrete kind, combined with the default one
// by All: a resource is deferred only if it synced at its current generation
// and nobody has asked for it sooner.
func ExampleTyped() {
	normal := exampleWidget("db-a")
	urgent := exampleWidget("db-urgent")
	urgent.Annotations = map[string]string{"spread.test/urgent": "true"}

	r := spread.New(observer{}, newCache(normal, urgent), &Widget{}, spread.Options{
		Window: time.Hour,
		Jitter: func(window time.Duration) time.Duration { return window / 2 },
		Deferrable: spread.All(
			spread.SyncedAtCurrentGeneration,
			spread.Typed(func(w *Widget) bool {
				return w.Annotations["spread.test/urgent"] == ""
			}),
		),
	})

	for _, w := range []*Widget{normal, urgent} {
		res, err := r.Reconcile(context.Background(), requestFor(w))
		if err != nil {
			panic(err)
		}
		if res.RequeueAfter > 0 {
			fmt.Printf("%s deferred by %v\n", w.Name, res.RequeueAfter)
		}
	}

	// Output:
	// db-a deferred by 30m0s
	// observed db-urgent
}
