// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

const testDigestImage = "ghcr.io/example/ax-factory-runner@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

type fakeAXClient struct {
	v1alpha1.AXClient

	mu    sync.Mutex
	tasks map[string]*v1alpha1.Task

	createCalls  int
	resumeCalls  int
	suspendCalls int
	deleteCalls  int

	resumeErr    error
	resumeState  v1alpha1.TaskState
	suspendState v1alpha1.TaskState
}

func newFakeAXClient() *fakeAXClient {
	return &fakeAXClient{
		tasks:        make(map[string]*v1alpha1.Task),
		resumeState:  v1alpha1.TaskState_TASK_STATE_RUNNING,
		suspendState: v1alpha1.TaskState_TASK_STATE_SUSPENDED,
	}
}

func taskKey(atespace, name string) string {
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	return atespace + "/" + name
}

func (f *fakeAXClient) GetTask(_ context.Context, req *v1alpha1.GetTaskRequest, _ ...grpc.CallOption) (*v1alpha1.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.tasks[taskKey(req.GetAtespace(), req.GetName())]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "task %s/%s not found", req.GetAtespace(), req.GetName())
	}
	return proto.Clone(t).(*v1alpha1.Task), nil
}

func (f *fakeAXClient) CreateTask(_ context.Context, req *v1alpha1.CreateTaskRequest, _ ...grpc.CallOption) (*v1alpha1.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls++
	t := proto.Clone(req.GetTask()).(*v1alpha1.Task)
	key := taskKey(t.GetMetadata().GetAtespace(), t.GetMetadata().GetName())
	if _, exists := f.tasks[key]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "task %s already exists", key)
	}
	t.Status = &v1alpha1.TaskStatus{
		Actor: t.GetMetadata().GetName(),
		State: v1alpha1.TaskState_TASK_STATE_SUSPENDED,
	}
	f.tasks[key] = t
	return proto.Clone(t).(*v1alpha1.Task), nil
}

func (f *fakeAXClient) ResumeTask(_ context.Context, req *v1alpha1.ResumeTaskRequest, _ ...grpc.CallOption) (*v1alpha1.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resumeCalls++
	key := taskKey(req.GetAtespace(), req.GetName())
	t, ok := f.tasks[key]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "task %s not found", key)
	}
	if f.resumeErr != nil {
		return nil, f.resumeErr
	}
	t.Status.State = f.resumeState
	return proto.Clone(t).(*v1alpha1.Task), nil
}

func (f *fakeAXClient) SuspendTask(_ context.Context, req *v1alpha1.SuspendTaskRequest, _ ...grpc.CallOption) (*v1alpha1.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.suspendCalls++
	key := taskKey(req.GetAtespace(), req.GetName())
	t, ok := f.tasks[key]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "task %s not found", key)
	}
	t.Status.State = f.suspendState
	return proto.Clone(t).(*v1alpha1.Task), nil
}

func (f *fakeAXClient) DeleteTask(_ context.Context, req *v1alpha1.DeleteTaskRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteCalls++
	key := taskKey(req.GetAtespace(), req.GetName())
	if _, ok := f.tasks[key]; !ok {
		return nil, status.Errorf(codes.NotFound, "task %s not found", key)
	}
	delete(f.tasks, key)
	return &emptypb.Empty{}, nil
}

func newFakeDynamicClient(t *testing.T, objs ...*unstructured.Unstructured) *dynamicfake.FakeDynamicClient {
	t.Helper()
	scheme := runtime.NewScheme()
	gvrToListKind := map[schema.GroupVersionResource]string{
		SandboxGVR: "SandboxList",
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, gvrToListKind)
	for _, obj := range objs {
		if err := client.Tracker().Create(SandboxGVR, obj.DeepCopy(), obj.GetNamespace()); err != nil {
			t.Fatalf("seed fake tracker for %s/%s: %v", obj.GetNamespace(), obj.GetName(), err)
		}
	}
	return client
}

func makeSandbox(ns, name string, replicas *int64, annotations map[string]string, container map[string]any) *unstructured.Unstructured {
	spec := map[string]any{}
	if replicas != nil {
		spec["replicas"] = *replicas
	}
	if container != nil {
		spec["podTemplate"] = map[string]any{
			"spec": map[string]any{
				"containers": []any{container},
			},
		}
	}
	meta := map[string]any{
		"name":       name,
		"namespace":  ns,
		"generation": int64(1),
		"labels": map[string]any{
			"sandbox":                         name,
			"factory.gemini.google.com/repo":  "demo",
			"factory.gemini.google.com/issue": "42",
		},
	}
	if annotations != nil {
		annAny := make(map[string]any, len(annotations))
		for k, v := range annotations {
			annAny[k] = v
		}
		meta["annotations"] = annAny
	}
	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "agents.x-k8s.io/v1alpha1",
			"kind":       "Sandbox",
			"metadata":   meta,
			"spec":       spec,
		},
	}
}

func int64Ptr(v int64) *int64 { return &v }

func getReadyCondition(t *testing.T, sb *unstructured.Unstructured) map[string]any {
	t.Helper()
	conds, found, err := unstructured.NestedSlice(sb.Object, "status", "conditions")
	if err != nil || !found {
		t.Fatalf("status.conditions missing (found=%v, err=%v)", found, err)
	}
	for _, c := range conds {
		m, ok := c.(map[string]any)
		if ok && m["type"] == ConditionTypeReady {
			return m
		}
	}
	t.Fatalf("Ready condition not found in %v", conds)
	return nil
}

func TestTaskName_RFC1123AndDeterministic(t *testing.T) {
	rfc1123 := regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

	cases := []struct {
		ns, name string
		want     string
	}{
		{"ax-overseer-proto", "fix-demo-1", "sb-ax-overseer-proto-fix-demo-1"},
		{"default", "s1", "sb-default-s1"},
	}
	for _, tc := range cases {
		got := TaskName(tc.ns, tc.name)
		if got != tc.want {
			t.Errorf("TaskName(%q, %q) = %q, want %q", tc.ns, tc.name, got, tc.want)
		}
		if !rfc1123.MatchString(got) || len(got) > 63 {
			t.Errorf("TaskName(%q, %q) = %q violates RFC-1123", tc.ns, tc.name, got)
		}
	}

	longName := TaskName("very-long-kubernetes-namespace-name", "fix-super-long-repository-name-issue-1234567890")
	if len(longName) > 63 || !rfc1123.MatchString(longName) {
		t.Fatalf("truncated TaskName = %q (len=%d) violates RFC-1123", longName, len(longName))
	}
	if longName != TaskName("very-long-kubernetes-namespace-name", "fix-super-long-repository-name-issue-1234567890") {
		t.Fatal("TaskName is not deterministic")
	}

	special := TaskName("Team_A", "Fix.Issue/99")
	if len(special) > 63 || !rfc1123.MatchString(special) {
		t.Fatalf("sanitized TaskName = %q violates RFC-1123", special)
	}
}

func TestReconciler_CreateAndResumeConvergesToRunning(t *testing.T) {
	ctx := context.Background()
	sb := makeSandbox("ax-overseer-proto", "fix-demo-1", nil, nil, map[string]any{
		"name":  "sandbox",
		"image": "ghcr.io/example/factory-golang:latest",
		"command": []any{
			"sh", "-c", "if command -v tini >/dev/null 2>&1; then exec tini -- factory daemon; fi; exec factory daemon",
		},
		"env": []any{
			map[string]any{"name": "CUSTOM_VAR", "value": "hello"},
			map[string]any{"name": "SECRET_TOKEN", "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": "gh-token", "key": "token"}}},
		},
		"resources": map[string]any{
			"limits": map[string]any{
				"cpu":               "4000m",
				"memory":            "6Gi",
				"ephemeral-storage": "6Gi",
			},
		},
	})
	_ = unstructured.SetNestedSlice(sb.Object, []any{
		map[string]any{
			"name":   "secret-vol-gh",
			"secret": map[string]any{"secretName": "gh-secret"},
		},
	}, "spec", "podTemplate", "spec", "volumes")

	kube := newFakeDynamicClient(t, sb)
	ax := newFakeAXClient()
	ax.resumeState = v1alpha1.TaskState_TASK_STATE_RESUMING

	fixedNow := time.Date(2026, 12, 4, 15, 0, 0, 0, time.UTC)
	r := NewReconciler(kube, ax, Config{
		Namespace:       "ax-overseer-proto",
		DefaultAtespace: "default",
		DefaultImage:    testDigestImage,
		RequeueInterval: 2 * time.Second,
		Now:             func() time.Time { return fixedNow },
	})

	// Pass 1: creates Task, calls ResumeTask -> RESUMING, requests 2s requeue.
	res, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-demo-1")
	if err != nil {
		t.Fatalf("Reconcile pass 1 error = %v", err)
	}
	if res.RequeueAfter != 2*time.Second {
		t.Fatalf("Reconcile pass 1 RequeueAfter = %v, want 2s", res.RequeueAfter)
	}
	if ax.createCalls != 1 || ax.resumeCalls != 1 {
		t.Fatalf("AX calls create=%d resume=%d, want 1, 1", ax.createCalls, ax.resumeCalls)
	}

	gotSB, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Get(ctx, "fix-demo-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get sandbox: %v", err)
	}
	if !slices.Contains(gotSB.GetFinalizers(), FinalizerTaskCleanup) {
		t.Fatalf("finalizers = %v, want %q", gotSB.GetFinalizers(), FinalizerTaskCleanup)
	}
	ann := gotSB.GetAnnotations()
	wantTaskName := TaskName("ax-overseer-proto", "fix-demo-1")
	if ann[AnnotationAtespace] != "default" ||
		ann[AnnotationTask] != wantTaskName ||
		ann[AnnotationActor] != wantTaskName ||
		ann[AnnotationTarget] != "default/"+wantTaskName ||
		ann[AnnotationState] != "RESUMING" {
		t.Fatalf("unexpected annotations after pass 1: %+v", ann)
	}
	if !strings.Contains(ann[AnnotationWarnings], "valueFrom") || !strings.Contains(ann[AnnotationWarnings], "secret volume") {
		t.Fatalf("expected warnings annotation for valueFrom and secret volume, got %q", ann[AnnotationWarnings])
	}
	if rep, _, _ := unstructured.NestedInt64(gotSB.Object, "status", "replicas"); rep != 0 {
		t.Fatalf("status.replicas while RESUMING = %d, want 0", rep)
	}
	cond := getReadyCondition(t, gotSB)
	if cond["status"] != "False" || cond["reason"] != "Resuming" {
		t.Fatalf("Ready condition while RESUMING = %+v", cond)
	}

	// Verify created AX Task spec details.
	created := ax.tasks[taskKey("default", wantTaskName)]
	if created == nil {
		t.Fatal("created task missing from fake AX")
	}
	if !created.GetSpec().GetDebug() {
		t.Error("expected created Task Spec.Debug == true")
	}
	if created.GetSpec().GetProfile().GetImage() != testDigestImage {
		t.Errorf("Profile.Image = %q, want %q", created.GetSpec().GetProfile().GetImage(), testDigestImage)
	}
	if limits := created.GetSpec().GetProfile().GetResources().GetLimits(); limits.GetCpu() != "4000m" || limits.GetMemory() != "6Gi" {
		t.Errorf("Profile.Resources.Limits = %+v, want cpu=4000m memory=6Gi", limits)
	}
	if !slices.Equal(created.GetSpec().GetCommands(), []string{"factory", "daemon"}) {
		t.Errorf("Commands = %v, want [factory daemon]", created.GetSpec().GetCommands())
	}
	labels := created.GetMetadata().GetLabels()
	if labels[LabelSandboxNamespace] != "ax-overseer-proto" || labels[LabelSandboxName] != "fix-demo-1" || labels["factory.gemini.google.com/repo"] != "demo" {
		t.Errorf("unexpected Task labels: %+v", labels)
	}
	envMap := make(map[string]string)
	for _, e := range created.GetSpec().GetEnv() {
		envMap[e.GetName()] = e.GetValue()
	}
	for k, want := range map[string]string{
		"CUSTOM_VAR": "hello",
		"HOME":       "/workspaces/.home",
		"GOCACHE":    "/workspaces/.cache/go-build",
		"GOMODCACHE": "/workspaces/.cache/mod",
		"TMPDIR":     "/workspaces/.tmp",
	} {
		if envMap[k] != want {
			t.Errorf("Task env[%q] = %q, want %q", k, envMap[k], want)
		}
	}
	if _, hasSecret := envMap["SECRET_TOKEN"]; hasSecret {
		t.Error("expected valueFrom env var SECRET_TOKEN to be skipped")
	}

	// Pass 2: Substrate actor transitions to RUNNING -> converges, no requeue.
	ax.tasks[taskKey("default", wantTaskName)].Status.State = v1alpha1.TaskState_TASK_STATE_RUNNING
	res2, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-demo-1")
	if err != nil {
		t.Fatalf("Reconcile pass 2 error = %v", err)
	}
	if res2.RequeueAfter != 0 {
		t.Fatalf("Reconcile pass 2 RequeueAfter = %v, want 0", res2.RequeueAfter)
	}

	gotSB2, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Get(ctx, "fix-demo-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get sandbox pass 2: %v", err)
	}
	if gotSB2.GetAnnotations()[AnnotationState] != "RUNNING" {
		t.Fatalf("state annotation = %q, want RUNNING", gotSB2.GetAnnotations()[AnnotationState])
	}
	if rep, _, _ := unstructured.NestedInt64(gotSB2.Object, "status", "replicas"); rep != 1 {
		t.Fatalf("status.replicas when RUNNING = %d, want 1", rep)
	}
	cond2 := getReadyCondition(t, gotSB2)
	if cond2["status"] != "True" || cond2["reason"] != "Ready" {
		t.Fatalf("Ready condition when RUNNING = %+v", cond2)
	}
}

func TestReconciler_SuspendAndResumeLifecycle(t *testing.T) {
	ctx := context.Background()
	sb := makeSandbox("ax-overseer-proto", "fix-pause-1", int64Ptr(1), nil, map[string]any{"name": "sandbox"})
	kube := newFakeDynamicClient(t, sb)
	ax := newFakeAXClient()

	r := NewReconciler(kube, ax, Config{
		DefaultAtespace: "default",
		DefaultImage:    testDigestImage,
	})

	// Initial reconcile -> RUNNING
	if _, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-pause-1"); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	// Scale replicas -> 0: calls SuspendTask and marks Suspended.
	cur, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Get(ctx, "fix-pause-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get sandbox: %v", err)
	}
	_ = unstructured.SetNestedField(cur.Object, int64(0), "spec", "replicas")
	if _, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Update(ctx, cur, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update replicas=0: %v", err)
	}

	res, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-pause-1")
	if err != nil {
		t.Fatalf("suspend reconcile: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("suspend RequeueAfter = %v, want 0", res.RequeueAfter)
	}
	if ax.suspendCalls != 1 {
		t.Fatalf("suspendCalls = %d, want 1", ax.suspendCalls)
	}

	suspendedSB, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Get(ctx, "fix-pause-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get suspended sandbox: %v", err)
	}
	if suspendedSB.GetAnnotations()[AnnotationState] != "SUSPENDED" {
		t.Fatalf("state = %q, want SUSPENDED", suspendedSB.GetAnnotations()[AnnotationState])
	}
	if rep, _, _ := unstructured.NestedInt64(suspendedSB.Object, "status", "replicas"); rep != 0 {
		t.Fatalf("status.replicas = %d, want 0", rep)
	}
	cond := getReadyCondition(t, suspendedSB)
	if cond["status"] != "False" || cond["reason"] != "Suspended" {
		t.Fatalf("Ready condition when suspended = %+v", cond)
	}

	// Scale replicas 0 -> 1: calls ResumeTask on existing task and returns to RUNNING.
	_ = unstructured.SetNestedField(suspendedSB.Object, int64(1), "spec", "replicas")
	if _, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Update(ctx, suspendedSB, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update replicas=1: %v", err)
	}

	if _, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-pause-1"); err != nil {
		t.Fatalf("resume reconcile: %v", err)
	}
	if ax.createCalls != 1 || ax.resumeCalls != 2 {
		t.Fatalf("AX calls create=%d resume=%d, want 1, 2", ax.createCalls, ax.resumeCalls)
	}

	resumedSB, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Get(ctx, "fix-pause-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get resumed sandbox: %v", err)
	}
	if resumedSB.GetAnnotations()[AnnotationState] != "RUNNING" {
		t.Fatalf("state after resume = %q, want RUNNING", resumedSB.GetAnnotations()[AnnotationState])
	}
	if rep, _, _ := unstructured.NestedInt64(resumedSB.Object, "status", "replicas"); rep != 1 {
		t.Fatalf("status.replicas after resume = %d, want 1", rep)
	}
}

func TestReconciler_WorkspaceBindingOmitsProfile(t *testing.T) {
	ctx := context.Background()
	sb := makeSandbox("ax-overseer-proto", "fix-ws-1", int64Ptr(1), map[string]string{
		AnnotationAtespace:  "team-ate",
		AnnotationWorkspace: "prewarmed-go-ws",
		AnnotationGateway:   "default-egress",
	}, map[string]any{
		"name":  "sandbox",
		"image": "ghcr.io/example/factory-golang:latest",
		"resources": map[string]any{
			"limits": map[string]any{"cpu": "2000m", "memory": "4Gi"},
		},
	})

	kube := newFakeDynamicClient(t, sb)
	ax := newFakeAXClient()
	r := NewReconciler(kube, ax, Config{
		DefaultAtespace: "default",
		DefaultImage:    testDigestImage,
	})

	if _, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-ws-1"); err != nil {
		t.Fatalf("Reconcile error = %v", err)
	}

	wantTaskName := TaskName("ax-overseer-proto", "fix-ws-1")
	created := ax.tasks[taskKey("team-ate", wantTaskName)]
	if created == nil {
		t.Fatalf("task not created in atespace team-ate")
	}
	if created.GetSpec().GetProfile() != nil {
		t.Fatalf("expected Profile to be nil when Workspace is bound, got %+v", created.GetSpec().GetProfile())
	}
	ws := created.GetSpec().GetWorkspace()
	if ws == nil || ws.GetName() != "prewarmed-go-ws" || ws.GetPath() != "/workspace" {
		t.Fatalf("WorkspaceRef = %+v, want name=prewarmed-go-ws path=/workspace", ws)
	}
	if gw := created.GetSpec().GetGateway(); gw == nil || gw.GetName() != "default-egress" {
		t.Fatalf("GatewayRef = %+v, want default-egress", gw)
	}

	gotSB, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Get(ctx, "fix-ws-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get sandbox: %v", err)
	}
	if gotSB.GetAnnotations()[AnnotationTarget] != "team-ate/"+wantTaskName {
		t.Fatalf("target annotation = %q, want %q", gotSB.GetAnnotations()[AnnotationTarget], "team-ate/"+wantTaskName)
	}
}

func TestReconciler_CapacityBackoff(t *testing.T) {
	for _, code := range []codes.Code{codes.ResourceExhausted, codes.Unavailable} {
		t.Run(code.String(), func(t *testing.T) {
			ctx := context.Background()
			sb := makeSandbox("ax-overseer-proto", "fix-cap-1", int64Ptr(1), nil, map[string]any{"name": "sandbox"})
			kube := newFakeDynamicClient(t, sb)
			ax := newFakeAXClient()
			ax.resumeErr = status.Errorf(code, "substrate worker pool saturated")

			r := NewReconciler(kube, ax, Config{
				DefaultAtespace: "default",
				DefaultImage:    testDigestImage,
				CapacityBackoff: 5 * time.Second,
			})

			res, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-cap-1")
			if err != nil {
				t.Fatalf("expected nil error on capacity backoff, got %v", err)
			}
			if !res.RateLimit || res.RequeueAfter != 5*time.Second {
				t.Fatalf("result = %+v, want RateLimit=true RequeueAfter=5s", res)
			}

			gotSB, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Get(ctx, "fix-cap-1", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get sandbox: %v", err)
			}
			if gotSB.GetAnnotations()[AnnotationState] != StateWaitingCapacity {
				t.Fatalf("state annotation = %q, want %q", gotSB.GetAnnotations()[AnnotationState], StateWaitingCapacity)
			}
			if rep, _, _ := unstructured.NestedInt64(gotSB.Object, "status", "replicas"); rep != 0 {
				t.Fatalf("status.replicas = %d, want 0", rep)
			}
			cond := getReadyCondition(t, gotSB)
			if cond["status"] != "False" || cond["reason"] != "WaitingCapacity" {
				t.Fatalf("Ready condition = %+v, want False/WaitingCapacity", cond)
			}

			// Next reconcile once capacity recovers resumes the already-created suspended task.
			ax.resumeErr = nil
			res2, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-cap-1")
			if err != nil {
				t.Fatalf("recovery reconcile error = %v", err)
			}
			if res2.RequeueAfter != 0 || res2.RateLimit {
				t.Fatalf("recovery result = %+v, want zero", res2)
			}
			if ax.createCalls != 1 || ax.resumeCalls != 2 {
				t.Fatalf("AX calls create=%d resume=%d, want 1, 2", ax.createCalls, ax.resumeCalls)
			}
		})
	}
}

func TestReconciler_DeleteFinalizerCleanup(t *testing.T) {
	ctx := context.Background()
	sb := makeSandbox("ax-overseer-proto", "fix-del-1", int64Ptr(1), nil, map[string]any{"name": "sandbox"})
	kube := newFakeDynamicClient(t, sb)
	ax := newFakeAXClient()
	r := NewReconciler(kube, ax, Config{
		DefaultAtespace: "default",
		DefaultImage:    testDigestImage,
	})

	// Create task + attach finalizer.
	if _, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-del-1"); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	// Mark Sandbox for deletion (keep another finalizer to verify we only remove ours).
	cur, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Get(ctx, "fix-del-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get sandbox: %v", err)
	}
	now := metav1.Now()
	cur.SetDeletionTimestamp(&now)
	cur.SetFinalizers(append(cur.GetFinalizers(), "other.example.com/keep"))
	if _, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Update(ctx, cur, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("set deletionTimestamp: %v", err)
	}

	if _, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-del-1"); err != nil {
		t.Fatalf("delete reconcile error = %v", err)
	}
	if ax.deleteCalls != 1 {
		t.Fatalf("deleteCalls = %d, want 1", ax.deleteCalls)
	}
	if len(ax.tasks) != 0 {
		t.Fatalf("expected AX task deleted, remaining: %+v", ax.tasks)
	}

	after, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Get(ctx, "fix-del-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get sandbox after delete reconcile: %v", err)
	}
	if slices.Contains(after.GetFinalizers(), FinalizerTaskCleanup) {
		t.Fatalf("finalizer %q was not removed: %v", FinalizerTaskCleanup, after.GetFinalizers())
	}
	if !slices.Contains(after.GetFinalizers(), "other.example.com/keep") {
		t.Fatalf("unrelated finalizer was unexpectedly removed: %v", after.GetFinalizers())
	}

	// Deleting a sandbox whose AX Task is already Gone (NotFound) still clears the finalizer cleanly.
	cur2 := after.DeepCopy()
	cur2.SetFinalizers([]string{FinalizerTaskCleanup})
	if _, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Update(ctx, cur2, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("re-add finalizer: %v", err)
	}
	if _, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-del-1"); err != nil {
		t.Fatalf("delete reconcile with NotFound AX task error = %v", err)
	}
	after2, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Get(ctx, "fix-del-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get sandbox after 2nd delete reconcile: %v", err)
	}
	if len(after2.GetFinalizers()) != 0 {
		t.Fatalf("expected finalizers cleared on NotFound AX task, got %v", after2.GetFinalizers())
	}
}

func TestReconciler_ImageOverrideAndEmptyActorOmitsTarget(t *testing.T) {
	ctx := context.Background()
	overrideImg := "ghcr.io/example/custom-runner@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	sb := makeSandbox("ax-overseer-proto", "fix-img-1", int64Ptr(1), map[string]string{
		AnnotationImage: overrideImg,
	}, map[string]any{"name": "sandbox"})
	kube := newFakeDynamicClient(t, sb)
	ax := newFakeAXClient()
	// Pre-seed task with empty actor in RESUMING state after creation by using a custom wrapper or checking override.
	r := NewReconciler(kube, ax, Config{
		DefaultAtespace: "default",
		DefaultImage:    testDigestImage,
	})

	if _, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-img-1"); err != nil {
		t.Fatalf("Reconcile error = %v", err)
	}
	wantTask := TaskName("ax-overseer-proto", "fix-img-1")
	created := ax.tasks[taskKey("default", wantTask)]
	if created.GetSpec().GetProfile().GetImage() != overrideImg {
		t.Fatalf("Profile.Image = %q, want override %q", created.GetSpec().GetProfile().GetImage(), overrideImg)
	}

	// Verify target annotation is NOT set when task.Status.Actor is empty.
	sb2 := makeSandbox("ax-overseer-proto", "fix-noactor-1", int64Ptr(1), nil, map[string]any{"name": "sandbox"})
	kube2 := newFakeDynamicClient(t, sb2)
	ax2 := newFakeAXClient()
	wantTask2 := TaskName("ax-overseer-proto", "fix-noactor-1")
	ax2.tasks[taskKey("default", wantTask2)] = &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: wantTask2, Atespace: "default"},
		Status:   &v1alpha1.TaskStatus{Actor: "", State: v1alpha1.TaskState_TASK_STATE_RESUMING},
	}
	r2 := NewReconciler(kube2, ax2, Config{
		DefaultAtespace: "default",
		DefaultImage:    testDigestImage,
	})
	res, err := r2.Reconcile(ctx, "ax-overseer-proto", "fix-noactor-1")
	if err != nil {
		t.Fatalf("Reconcile noactor error = %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Fatal("expected requeue while RESUMING")
	}
	got2, err := kube2.Resource(SandboxGVR).Namespace("ax-overseer-proto").Get(ctx, "fix-noactor-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get fix-noactor-1: %v", err)
	}
	if _, hasTarget := got2.GetAnnotations()[AnnotationTarget]; hasTarget {
		t.Fatalf("expected %q unset when actor is empty, got %+v", AnnotationTarget, got2.GetAnnotations())
	}
}

func TestReconciler_RunInformerLoop(t *testing.T) {
	sb := makeSandbox("ax-overseer-proto", "fix-loop-1", int64Ptr(1), nil, map[string]any{"name": "sandbox"})
	kube := newFakeDynamicClient(t, sb)
	ax := newFakeAXClient()
	r := NewReconciler(kube, ax, Config{
		Namespace:       "ax-overseer-proto",
		DefaultAtespace: "default",
		DefaultImage:    testDigestImage,
		ResyncPeriod:    time.Second,
		Workers:         1,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- r.Run(ctx)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		got, err := kube.Resource(SandboxGVR).Namespace("ax-overseer-proto").Get(context.Background(), "fix-loop-1", metav1.GetOptions{})
		if err == nil && got.GetAnnotations()[AnnotationState] == "RUNNING" {
			cancel()
			if runErr := <-done; runErr != nil {
				t.Fatalf("Run exited with error: %v", runErr)
			}
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	cancel()
	<-done
	t.Fatal("timed out waiting for Reconciler.Run informer loop to reconcile Sandbox to RUNNING")
}

type fakeTemplateProvisioner struct {
	gotAtespace string
	gotImage    string
	gotCPU      string
	gotMem      string
	name        string
	calls       int
}

func (f *fakeTemplateProvisioner) EnsureRunnerTemplate(_ context.Context, atespace, image, cpuLimit, memLimit string) (string, error) {
	f.calls++
	f.gotAtespace = atespace
	f.gotImage = image
	f.gotCPU = cpuLimit
	f.gotMem = memLimit
	return f.name, nil
}

func TestReconciler_TemplateProvisionerAndAteTemplateOverride(t *testing.T) {
	ctx := context.Background()

	// 1. TemplateProvisioner sets spec.profile.ateTemplate and omits spec.profile.image.
	sb := makeSandbox("ax-overseer-proto", "fix-tpl-1", int64Ptr(1), nil, map[string]any{
		"name": "sandbox",
		"resources": map[string]any{
			"limits": map[string]any{"cpu": "2000m", "memory": "4Gi"},
		},
	})
	kube := newFakeDynamicClient(t, sb)
	ax := newFakeAXClient()
	prov := &fakeTemplateProvisioner{name: "ov-factory-1234567890abcdef"}
	r := NewReconciler(kube, ax, Config{
		DefaultAtespace:     "default",
		DefaultImage:        testDigestImage,
		TemplateProvisioner: prov,
	})
	if _, err := r.Reconcile(ctx, "ax-overseer-proto", "fix-tpl-1"); err != nil {
		t.Fatalf("Reconcile error = %v", err)
	}
	if prov.calls != 1 || prov.gotImage != testDigestImage || prov.gotCPU != "2000m" || prov.gotMem != "4Gi" {
		t.Fatalf("unexpected provisioner call: %+v", prov)
	}
	created := ax.tasks[taskKey("default", TaskName("ax-overseer-proto", "fix-tpl-1"))]
	if got := created.GetSpec().GetProfile().GetAteTemplate().GetName(); got != prov.name {
		t.Fatalf("Profile.AteTemplate.Name = %q, want %q", got, prov.name)
	}
	if got := created.GetSpec().GetProfile().GetImage(); got != "" {
		t.Fatalf("Profile.Image = %q, want empty when AteTemplate is used", got)
	}

	// 2. Explicit ax.google.com/ate-template overrides provisioner.
	sb2 := makeSandbox("ax-overseer-proto", "fix-tpl-2", int64Ptr(1), map[string]string{
		AnnotationAteTemplate: "custom-ate-tpl",
	}, map[string]any{"name": "sandbox"})
	kube2 := newFakeDynamicClient(t, sb2)
	ax2 := newFakeAXClient()
	prov2 := &fakeTemplateProvisioner{name: "should-not-be-called"}
	r2 := NewReconciler(kube2, ax2, Config{
		DefaultAtespace:     "default",
		DefaultImage:        testDigestImage,
		TemplateProvisioner: prov2,
	})
	if _, err := r2.Reconcile(ctx, "ax-overseer-proto", "fix-tpl-2"); err != nil {
		t.Fatalf("Reconcile override error = %v", err)
	}
	if prov2.calls != 0 {
		t.Fatalf("expected 0 provisioner calls on explicit ate-template override, got %d", prov2.calls)
	}
	created2 := ax2.tasks[taskKey("default", TaskName("ax-overseer-proto", "fix-tpl-2"))]
	if got := created2.GetSpec().GetProfile().GetAteTemplate().GetName(); got != "custom-ate-tpl" {
		t.Fatalf("Profile.AteTemplate.Name = %q, want custom-ate-tpl", got)
	}

	// 3. Workspace binding still omits spec.profile completely even when TemplateProvisioner is set.
	sb3 := makeSandbox("ax-overseer-proto", "fix-tpl-3", int64Ptr(1), map[string]string{
		AnnotationWorkspace: "ov-proto-warm-ws",
	}, map[string]any{"name": "sandbox"})
	kube3 := newFakeDynamicClient(t, sb3)
	ax3 := newFakeAXClient()
	prov3 := &fakeTemplateProvisioner{name: "should-not-be-called"}
	r3 := NewReconciler(kube3, ax3, Config{
		DefaultAtespace:     "default",
		DefaultImage:        testDigestImage,
		TemplateProvisioner: prov3,
	})
	if _, err := r3.Reconcile(ctx, "ax-overseer-proto", "fix-tpl-3"); err != nil {
		t.Fatalf("Reconcile workspace error = %v", err)
	}
	if prov3.calls != 0 {
		t.Fatalf("expected 0 provisioner calls when binding workspace, got %d", prov3.calls)
	}
	created3 := ax3.tasks[taskKey("default", TaskName("ax-overseer-proto", "fix-tpl-3"))]
	if created3.GetSpec().GetProfile() != nil {
		t.Fatalf("expected nil Profile when binding workspace, got %+v", created3.GetSpec().GetProfile())
	}
}
