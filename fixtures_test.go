package spread_test

import (
	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// Widget is a stand-in for a reconciled kind, carrying every status shape the
// bundled predicates read: crossplane's conditions, the standard
// []metav1.Condition, and a bare observedGeneration. A local type rather than
// an import, so the tests do not turn into a test of somebody else's CRD.

var groupVersion = schema.GroupVersion{Group: "spread.test", Version: "v1"}

type WidgetStatus struct {
	xpv2.ConditionedStatus `json:",inline"`

	// MetaConditions is the standard condition list, named apart from the
	// crossplane one it sits beside so that neither shadows the other.
	MetaConditions []metav1.Condition `json:"metaConditions,omitempty"`

	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

type Widget struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata"`

	Status WidgetStatus `json:"status"`
}

type WidgetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata"`
	Items           []Widget `json:"items"`
}

// The accessors the predicates ask for, each as a separate anonymous interface,
// so a Widget answers all three.

func (w *Widget) GetCondition(ct xpv2.ConditionType) xpv2.Condition { return w.Status.GetCondition(ct) }
func (w *Widget) SetConditions(c ...xpv2.Condition)                 { w.Status.SetConditions(c...) }
func (w *Widget) GetConditions() []metav1.Condition                 { return w.Status.MetaConditions }
func (w *Widget) GetObservedGeneration() int64                      { return w.Status.ObservedGeneration }

func (in *WidgetStatus) DeepCopyInto(out *WidgetStatus) {
	*out = *in
	in.ConditionedStatus.DeepCopyInto(&out.ConditionedStatus)
	if in.MetaConditions != nil {
		out.MetaConditions = make([]metav1.Condition, len(in.MetaConditions))
		for i := range in.MetaConditions {
			in.MetaConditions[i].DeepCopyInto(&out.MetaConditions[i])
		}
	}
}

func (w *Widget) DeepCopyInto(out *Widget) {
	*out = *w
	out.TypeMeta = w.TypeMeta
	w.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	w.Status.DeepCopyInto(&out.Status)
}

func (w *Widget) DeepCopy() *Widget {
	if w == nil {
		return nil
	}
	out := new(Widget)
	w.DeepCopyInto(out)
	return out
}

func (w *Widget) DeepCopyObject() runtime.Object {
	if c := w.DeepCopy(); c != nil {
		return c
	}
	return nil
}

func (l *WidgetList) DeepCopyObject() runtime.Object {
	if l == nil {
		return nil
	}
	out := new(WidgetList)
	out.TypeMeta = l.TypeMeta
	l.ListMeta.DeepCopyInto(&out.ListMeta)
	if l.Items != nil {
		out.Items = make([]Widget, len(l.Items))
		for i := range l.Items {
			l.Items[i].DeepCopyInto(&out.Items[i])
		}
	}
	return out
}

// newScheme registers Widget so the fake client can store one.
func newScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	s.AddKnownTypes(groupVersion, &Widget{}, &WidgetList{})
	metav1.AddToGroupVersion(s, groupVersion)
	return s
}

// newCache stands in for the manager's cached client, which is what a
// Reconciler reads its objects from.
func newCache(objects ...client.Object) client.Reader {
	return fake.NewClientBuilder().WithScheme(newScheme()).WithObjects(objects...).Build()
}

// newWidget is a widget at the given generation with an empty status: one the
// controller has never successfully reconciled.
func newWidget(generation int64) *Widget {
	return &Widget{
		Name:       "widget",
		Namespace:  "default",
		Generation: generation,
	}
}

// syncedWidget is the one shape every bundled predicate agrees to defer.
func syncedWidget(generation int64) *Widget {
	w := newWidget(generation)
	w.SetConditions(xpCondition(xpv2.TypeSynced, corev1.ConditionTrue, generation))
	w.Status.MetaConditions = []metav1.Condition{
		metaCondition("Ready", metav1.ConditionTrue, generation),
	}
	w.Status.ObservedGeneration = generation
	return w
}

func xpCondition(ct xpv2.ConditionType, status corev1.ConditionStatus, generation int64) xpv2.Condition {
	return xpv2.Condition{
		Type:               ct,
		Status:             status,
		Reason:             "Testing",
		LastTransitionTime: metav1.Now(),
		ObservedGeneration: generation,
	}
}

func metaCondition(ct string, status metav1.ConditionStatus, generation int64) metav1.Condition {
	return metav1.Condition{
		Type:               ct,
		Status:             status,
		Reason:             "Testing",
		LastTransitionTime: metav1.Now(),
		ObservedGeneration: generation,
	}
}
