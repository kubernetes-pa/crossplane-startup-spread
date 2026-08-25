package spread_test

import (
	"testing"

	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	spread "github.com/kubernetes-pa/crossplane-startup-spread"
)

// A predicate that says yes when it should not is the expensive mistake: it
// makes real work wait out a window. Each of these therefore pins down the no
// cases as carefully as the yes.

func TestSyncedAtCurrentGeneration(t *testing.T) {
	t.Parallel()

	staleGeneration := syncedWidget(1)
	staleGeneration.Generation = 2

	unset := newWidget(1)
	unset.SetConditions(xpv2.Condition{Type: xpv2.TypeSynced, Status: corev1.ConditionTrue})

	tests := []struct {
		name string
		obj  client.Object
		want bool
	}{
		{name: "synced at this generation", obj: syncedWidget(1), want: true},
		{name: "no conditions at all", obj: newWidget(1)},
		{name: "synced at an older generation", obj: staleGeneration},
		{name: "synced without an observed generation", obj: unset},
		{name: "not a crossplane resource", obj: &corev1.ConfigMap{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := spread.SyncedAtCurrentGeneration(tt.obj); got != tt.want {
				t.Errorf("SyncedAtCurrentGeneration = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestXPConditionTrueAtCurrentGeneration(t *testing.T) {
	t.Parallel()

	ready := newWidget(3)
	ready.SetConditions(xpCondition(xpv2.TypeReady, corev1.ConditionTrue, 3))

	notReady := newWidget(3)
	notReady.SetConditions(xpCondition(xpv2.TypeReady, corev1.ConditionUnknown, 3))

	pred := spread.XPConditionTrueAtCurrentGeneration(xpv2.TypeReady)

	if !pred(ready) {
		t.Error("a Ready widget was not deferrable")
	}
	if pred(notReady) {
		t.Error("a widget whose Ready is Unknown was deferrable")
	}
	// Synced True says nothing about Ready.
	if pred(syncedWidget(1)) {
		t.Error("a widget with no Ready condition was deferrable")
	}
}

func TestConditionTrueAtCurrentGeneration(t *testing.T) {
	t.Parallel()

	staleGeneration := syncedWidget(1)
	staleGeneration.Generation = 2

	falseCondition := newWidget(1)
	falseCondition.Status.MetaConditions = []metav1.Condition{
		metaCondition("Ready", metav1.ConditionFalse, 1),
	}

	pred := spread.ConditionTrueAtCurrentGeneration("Ready")

	tests := []struct {
		name string
		obj  client.Object
		want bool
	}{
		{name: "ready at this generation", obj: syncedWidget(1), want: true},
		{name: "no such condition", obj: newWidget(1)},
		{name: "ready at an older generation", obj: staleGeneration},
		{name: "not ready", obj: falseCondition},
		{name: "no condition accessor", obj: &corev1.ConfigMap{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := pred(tt.obj); got != tt.want {
				t.Errorf("ConditionTrueAtCurrentGeneration = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestObservedGenerationCurrent(t *testing.T) {
	t.Parallel()

	stale := syncedWidget(1)
	stale.Generation = 2

	tests := []struct {
		name string
		obj  client.Object
		want bool
	}{
		{name: "observed the current generation", obj: syncedWidget(4), want: true},
		{name: "observed an older generation", obj: stale},
		{name: "never observed", obj: newWidget(1)},
		{name: "no accessor", obj: &corev1.ConfigMap{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := spread.ObservedGenerationCurrent(tt.obj); got != tt.want {
				t.Errorf("ObservedGenerationCurrent = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestAll(t *testing.T) {
	t.Parallel()

	yes := func(client.Object) bool { return true }
	no := func(client.Object) bool { return false }

	tests := []struct {
		name  string
		preds []func(client.Object) bool
		want  bool
	}{
		{name: "no predicates defers", want: true},
		{name: "all agree", preds: []func(client.Object) bool{yes, yes}, want: true},
		{name: "one dissents", preds: []func(client.Object) bool{yes, no, yes}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := spread.All(tt.preds...)(newWidget(1)); got != tt.want {
				t.Errorf("All = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestTyped(t *testing.T) {
	t.Parallel()

	pred := spread.Typed(func(w *Widget) bool { return w.Generation == 7 })

	if !pred(newWidget(7)) {
		t.Error("a matching widget was not deferrable")
	}
	if pred(newWidget(1)) {
		t.Error("a non-matching widget was deferrable")
	}
	// A kind the predicate was not written for must not reach it.
	if pred(&corev1.ConfigMap{}) {
		t.Error("a ConfigMap reached a *Widget predicate")
	}
}

// Always defers whatever it is handed, since the deletion check has already
// run by the time a predicate is consulted.
func TestAlways(t *testing.T) {
	t.Parallel()

	if !spread.Always(newWidget(1)) {
		t.Error("Always did not defer")
	}
}
