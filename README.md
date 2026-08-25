# crossplane-startup-spread

[![Go Reference](https://pkg.go.dev/badge/github.com/kubernetes-pa/crossplane-startup-spread.svg)](https://pkg.go.dev/github.com/kubernetes-pa/crossplane-startup-spread)

> [!WARNING]
> **LLM-generated and unproven.** This code was written by a language model and
> has not been run under any production workload. It is an idea with tests,
> not a validated solution. Read it, judge it, and test it yourself before
> letting it near anything you care about.

Stagger a controller's first reconcile of each resource after the process
starts, so a restart arrives as a trickle rather than a burst.

A controller keeps no state across restarts: pending `RequeueAfter`s die with
the workqueue, and the informer's initial `List` enqueues every object at once —
each one a full reconcile, and for a Crossplane managed resource an `Observe`
against the external system. A provider polling once a day polls everything
within seconds of every deploy, crash or eviction.

`spread.Reconciler` wraps your reconciler and answers a resource's *first*
request with a `RequeueAfter` drawn from a window instead, provided that
resource can afford to wait. No work is skipped and nothing is persisted; only
the arrival times change.

```go
import spread "github.com/kubernetes-pa/crossplane-startup-spread"

return ctrl.NewControllerManagedBy(mgr).
    For(&v1alpha1.Database{}).
    Complete(spread.New(r, mgr.GetClient(), &v1alpha1.Database{}, spread.Options{
        Window: 30 * time.Minute,
    }))
```

Which resources wait and which do not, the bundled predicates, the options, and
where to place this relative to a rate limiter are all documented in the
[package documentation](https://pkg.go.dev/github.com/kubernetes-pa/crossplane-startup-spread).
