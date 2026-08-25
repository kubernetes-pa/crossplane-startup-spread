package spread

import (
	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Deferrable predicates answer one question: has this controller already done
// the work this object is asking for?
//
// Only an object whose answer is yes may be made to wait. Everything else is
// work the process has not done, and gets through at once — a resource that has
// never reconciled, one whose spec has moved on since it last did, one that is
// failing and wants its retry. Getting this wrong in the permissive direction
// does not corrupt anything, but it does delay real work by up to a window, so
// a predicate should say no whenever it is unsure.
//
// The deletion check is not a predicate: Reconciler applies it unconditionally,
// before any of these are called.

// SyncedAtCurrentGeneration defers a crossplane managed resource whose Synced
// condition is True and was recorded at the generation the object still has. It
// is the default.
//
// The generation comparison is what distinguishes "reconciled" from
// "reconciled, and then edited". It relies on the managed reconciler
// propagating metadata.generation into the condition, which
// crossplane-runtime's conditions.ObservedGenerationPropagationManager does and
// which crossplane-runtime v1.17 and later install by default. On a condition
// written before that, ObservedGeneration is zero and never equals a live
// object's generation, so an upgrade from such a version spreads nothing on its
// first restart and starts spreading on the next.
func SyncedAtCurrentGeneration(obj client.Object) bool {
	return XPConditionTrueAtCurrentGeneration(xpv2.TypeSynced)(obj)
}

// XPConditionTrueAtCurrentGeneration defers an object carrying the named
// crossplane condition as True at its current generation.
//
// Use it for a condition other than Synced — xpv2.TypeReady, or one of your
// own. The object must expose crossplane's accessor, which every type embedding
// xpv2.ConditionedStatus does.
func XPConditionTrueAtCurrentGeneration(ct xpv2.ConditionType) func(client.Object) bool {
	return func(obj client.Object) bool {
		c, ok := obj.(interface {
			GetCondition(xpv2.ConditionType) xpv2.Condition
		})
		if !ok {
			return false
		}
		cond := c.GetCondition(ct)
		return cond.Status == corev1.ConditionTrue && cond.ObservedGeneration == obj.GetGeneration()
	}
}

// ConditionTrueAtCurrentGeneration defers an object carrying the named
// metav1.Condition as True at its current generation.
//
// For controllers outside crossplane, whose status holds the standard
// []metav1.Condition rather than crossplane's own. The object must expose them,
// which is what the accessor below asks; a kubebuilder type does so with a
// method as small as:
//
//	func (o *YourKind) GetConditions() []metav1.Condition { return o.Status.Conditions }
func ConditionTrueAtCurrentGeneration(conditionType string) func(client.Object) bool {
	return func(obj client.Object) bool {
		c, ok := obj.(interface {
			GetConditions() []metav1.Condition
		})
		if !ok {
			return false
		}
		cond := meta.FindStatusCondition(c.GetConditions(), conditionType)
		return cond != nil &&
			cond.Status == metav1.ConditionTrue &&
			cond.ObservedGeneration == obj.GetGeneration()
	}
}

// ObservedGenerationCurrent defers an object whose status reports having
// observed the generation it currently has.
//
// The plainest signal there is, for a controller that keeps
// status.observedGeneration but no conditions worth reading. It says the spec
// has been acted on; unlike the condition predicates it says nothing about
// whether that succeeded, so a failing resource waits out the window with
// everything else.
func ObservedGenerationCurrent(obj client.Object) bool {
	c, ok := obj.(interface {
		GetObservedGeneration() int64
	})
	if !ok {
		return false
	}
	return c.GetObservedGeneration() == obj.GetGeneration()
}

// Always defers every object the deletion check allows.
//
// The honest choice when no status field distinguishes done from undone. It
// also delays a resource created moments before the restart by up to a window,
// so prefer a predicate that can tell.
func Always(client.Object) bool { return true }

// All defers an object only if every predicate agrees. No predicates defers
// everything, matching Always.
func All(preds ...func(client.Object) bool) func(client.Object) bool {
	return func(obj client.Object) bool {
		for _, p := range preds {
			if !p(obj) {
				return false
			}
		}
		return true
	}
}

// Typed adapts a predicate written against a concrete kind, so that callers
// need not assert the type themselves:
//
//	Deferrable: spread.Typed(func(cr *v1alpha1.Database) bool {
//		return cr.Status.Ready && cr.Spec.Paused == nil
//	}),
//
// An object of any other kind is not deferred, which cannot happen for a
// Reconciler whose prototype matches T.
func Typed[T client.Object](pred func(obj T) bool) func(client.Object) bool {
	return func(obj client.Object) bool {
		t, ok := obj.(T)
		if !ok {
			return false
		}
		return pred(t)
	}
}
