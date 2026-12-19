// protogen writes src/proto.schema: the protobuf field numbers of the
// Kubernetes types kib serves, read from the Go types of k8s.io/api by
// reflection, so kib can read the protobuf bodies clients send.
//
// Format: "@N Kind" starts message N (Kind only for top-level kinds, else "-");
// then one line per field: "num json flags kind [ref]" where flags are any of
// r (repeated), o (omitempty), i (inline), p (pointer: zero kept), or "-"; kind is s string, b bytes,
// v int, u bool, d double, m message (ref N), T time, U microtime, Q quantity,
// I int-or-string, D duration, R raw JSON, L a named list of strings, X/Y/Z a CRD schema or
// a bool / a list of schemas / a list of strings (ref the schema message), and M map
// (key kind, value kind [ref]).
package main

import (
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	certificatesv1 "k8s.io/api/certificates/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	eventsv1 "k8s.io/api/events/v1"
	flowcontrolv1 "k8s.io/api/flowcontrol/v1"
	networkingv1 "k8s.io/api/networking/v1"
	nodev1 "k8s.io/api/node/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	storagev1 "k8s.io/api/storage/v1"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiregv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	coordv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	resourcev1 "k8s.io/api/resource/v1"
	storagemigrationv1 "k8s.io/api/storagemigration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var ids = map[reflect.Type]int{}
var order []reflect.Type
var top = map[reflect.Type]string{}

func special(t reflect.Type) string {
	switch t.PkgPath() + "." + t.Name() {
	case "k8s.io/apimachinery/pkg/apis/meta/v1.Time":
		return "T"
	case "k8s.io/apimachinery/pkg/apis/meta/v1.MicroTime":
		return "U"
	case "k8s.io/apimachinery/pkg/api/resource.Quantity":
		return "Q"
	case "k8s.io/apimachinery/pkg/util/intstr.IntOrString":
		return "I"
	case "k8s.io/apimachinery/pkg/apis/meta/v1.Duration":
		return "D"
	case "k8s.io/apimachinery/pkg/runtime.RawExtension", "k8s.io/apimachinery/pkg/apis/meta/v1.FieldsV1",
		"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1.JSON":
		return "R"
	}
	// The schema-or-something types of CRDs: one JSON value, a message of alternatives in protobuf.
	switch t.Name() {
	case "JSONSchemaPropsOrBool":
		return fmt.Sprintf("X %d", id(schemaProps(t)))
	case "JSONSchemaPropsOrArray":
		return fmt.Sprintf("Y %d", id(schemaProps(t)))
	case "JSONSchemaPropsOrStringArray":
		return fmt.Sprintf("Z %d", id(schemaProps(t)))
	}
	return ""
}

// The JSONSchemaProps type a schema-or-something type holds.
func schemaProps(t reflect.Type) reflect.Type {
	f, _ := t.FieldByName("Schema")
	ft := f.Type
	for ft.Kind() == reflect.Ptr {
		ft = ft.Elem()
	}
	return ft
}

func id(t reflect.Type) int {
	if n, ok := ids[t]; ok {
		return n
	}
	ids[t] = len(order)
	order = append(order, t)
	return ids[t]
}

// kind of a value type: its letter, and a message id when it is one.
func kind(t reflect.Type) string {
	for t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if s := special(t); s != "" {
		return s
	}
	switch t.Kind() {
	case reflect.String:
		return "s"
	case reflect.Bool:
		return "u"
	case reflect.Int, reflect.Int32, reflect.Int64, reflect.Uint32, reflect.Uint64, reflect.Int8, reflect.Int16:
		return "v"
	case reflect.Float64, reflect.Float32:
		return "d"
	case reflect.Struct:
		return fmt.Sprintf("m %d", id(t))
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return "b"
		}
		if t.Name() != "" && t.Elem().Kind() == reflect.String {
			// A named list of strings (ExtraValue): a message of `repeated string items = 1`
			// in protobuf, a plain array in JSON.
			return "L"
		}
	}
	panic("unsupported type " + t.String())
}

func fields(t reflect.Type) []string {
	var out []string
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag := f.Tag.Get("protobuf")
		if tag == "" || tag == "-" {
			continue
		}
		parts := strings.Split(tag, ",")
		num := parts[1]
		js := strings.Split(f.Tag.Get("json"), ",")
		name := js[0]
		flags := ""
		for _, o := range js[1:] {
			if o == "omitempty" {
				flags += "o"
			}
			if o == "inline" {
				flags += "i"
			}
		}
		ft := f.Type
		var k string
		switch {
		case ft.Kind() == reflect.Map:
			k = "M " + strings.Split(kind(ft.Key()), " ")[0] + " " + kind(ft.Elem())
		case ft.Kind() == reflect.Slice && ft.Elem().Kind() != reflect.Uint8:
			flags += "r"
			k = kind(ft.Elem())
		default:
			k = kind(ft)
		}
		if ft.Kind() == reflect.Ptr {
			// Optional: an explicit zero (false, 0) is kept, unlike a plain omitempty field's.
			flags += "p"
		}
		if f.Anonymous && name == "" && !strings.Contains(flags, "i") {
			// An embedded struct without a JSON name: Go's JSON puts its fields in the parent.
			flags += "i"
		}
		if flags == "" {
			flags = "-"
		}
		if name == "" {
			name = "-"
		}
		out = append(out, fmt.Sprintf("%s %s %s %s", num, name, flags, k))
	}
	sort.SliceStable(out, func(a, b int) bool { return false })
	return out
}

// The API group and version of a type, from its Go package: k8s.io/api/apps/v1 is apps/v1,
// k8s.io/api/core/v1 is v1, metav1 types are v1 too.
func gv(t reflect.Type) string {
	parts := strings.Split(t.PkgPath(), "/")
	version := parts[len(parts)-1]
	group := parts[len(parts)-2]
	switch {
	case strings.HasPrefix(t.PkgPath(), "k8s.io/api/core/"), strings.HasPrefix(t.PkgPath(), "k8s.io/apimachinery/"):
		return version
	case strings.Contains(t.PkgPath(), "kube-aggregator"):
		return "apiregistration.k8s.io/" + version
	case strings.Contains(t.PkgPath(), "apiextensions-apiserver"):
		return "apiextensions.k8s.io/" + version
	case !strings.Contains(group, "."):
		known := map[string]string{"apps": "apps", "batch": "batch", "autoscaling": "autoscaling", "policy": "policy",
			"coordination": "coordination.k8s.io", "networking": "networking.k8s.io", "discovery": "discovery.k8s.io",
			"rbac": "rbac.authorization.k8s.io", "storage": "storage.k8s.io", "scheduling": "scheduling.k8s.io", "node": "node.k8s.io",
			"certificates": "certificates.k8s.io", "admissionregistration": "admissionregistration.k8s.io", "flowcontrol": "flowcontrol.apiserver.k8s.io",
			"events": "events.k8s.io", "authorization": "authorization.k8s.io", "authentication": "authentication.k8s.io",
			"apiextensions": "apiextensions.k8s.io", "resource": "resource.k8s.io", "storagemigration": "storagemigration.k8s.io"}
		if g, ok := known[group]; ok {
			return g + "/" + version
		}
	}
	return group + "/" + version
}

func main() {
	roots := []any{corev1.Pod{}, corev1.Namespace{}, corev1.Node{}, corev1.ComponentStatus{}, corev1.Service{}, corev1.Endpoints{}, corev1.ConfigMap{},
		corev1.Secret{}, corev1.ServiceAccount{}, corev1.Event{}, corev1.Binding{}, appsv1.Deployment{}, appsv1.ReplicaSet{},
		coordv1.Lease{}, metav1.DeleteOptions{}, policyv1.Eviction{}, autoscalingv1.Scale{}, metav1.Status{},
		corev1.LimitRange{}, corev1.PersistentVolumeClaim{}, corev1.PersistentVolume{}, corev1.PodTemplate{}, corev1.ReplicationController{},
		corev1.ResourceQuota{}, appsv1.ControllerRevision{}, appsv1.DaemonSet{}, appsv1.StatefulSet{}, batchv1.Job{}, batchv1.CronJob{},
		autoscalingv2.HorizontalPodAutoscaler{}, policyv1.PodDisruptionBudget{}, networkingv1.Ingress{}, networkingv1.IngressClass{},
		networkingv1.NetworkPolicy{}, networkingv1.ServiceCIDR{}, networkingv1.IPAddress{}, discoveryv1.EndpointSlice{},
		rbacv1.Role{}, rbacv1.RoleBinding{}, rbacv1.ClusterRole{}, rbacv1.ClusterRoleBinding{}, storagev1.StorageClass{},
		storagev1.VolumeAttachment{}, storagev1.CSIDriver{}, storagev1.CSINode{}, storagev1.CSIStorageCapacity{},
		schedulingv1.PriorityClass{}, nodev1.RuntimeClass{}, certificatesv1.CertificateSigningRequest{}, certificatesv1.ClusterTrustBundle{}, certificatesv1.PodCertificateRequest{},
		admissionv1.ValidatingWebhookConfiguration{}, admissionv1.MutatingWebhookConfiguration{},
		admissionv1.ValidatingAdmissionPolicy{}, admissionv1.ValidatingAdmissionPolicyBinding{},
		flowcontrolv1.FlowSchema{}, flowcontrolv1.PriorityLevelConfiguration{}, apiregv1.APIService{}, eventsv1.Event{},
		authorizationv1.SubjectAccessReview{}, authorizationv1.SelfSubjectAccessReview{}, authorizationv1.LocalSubjectAccessReview{},
		authorizationv1.SelfSubjectRulesReview{}, authenticationv1.TokenReview{}, authenticationv1.SelfSubjectReview{},
		apiextv1.CustomResourceDefinition{}, authenticationv1.TokenRequest{},
		admissionv1.MutatingAdmissionPolicy{}, admissionv1.MutatingAdmissionPolicyBinding{}, storagev1.VolumeAttributesClass{},
		resourcev1.ResourceClaim{}, resourcev1.ResourceClaimTemplate{}, resourcev1.ResourceSlice{}, resourcev1.DeviceClass{},
		resourcev1.DeviceTaintRule{}, storagemigrationv1.StorageVersionMigration{}, autoscalingv1.HorizontalPodAutoscaler{},
		schedulingv1alpha3.Workload{}, schedulingv1alpha3.PodGroup{}}
	for _, r := range roots {
		t := reflect.TypeOf(r)
		top[t] = gv(t) + "/" + t.Name()
		id(t)
	}
	var b strings.Builder
	for i := 0; i < len(order); i++ {
		t := order[i]
		name := top[t]
		if name == "" {
			name = "-"
		}
		fmt.Fprintf(&b, "@%d %s\n", i, name)
		for _, l := range fields(t) {
			b.WriteString(l + "\n")
		}
	}
	if err := os.WriteFile(os.Args[1], []byte(b.String()), 0o644); err != nil {
		panic(err)
	}
	fmt.Fprintf(os.Stderr, "%d messages, %d bytes\n", len(order), b.Len())
}
