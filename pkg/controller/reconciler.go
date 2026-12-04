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
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

const (
	defaultResyncPeriod    = 15 * time.Second
	defaultRequeueInterval = 2 * time.Second
	defaultCapacityBackoff = 5 * time.Second
	defaultWorkers         = 2
)

var defaultFactoryEnv = []struct {
	name  string
	value string
}{
	{name: "HOME", value: "/workspaces/.home"},
	{name: "GOCACHE", value: "/workspaces/.cache/go-build"},
	{name: "GOMODCACHE", value: "/workspaces/.cache/mod"},
	{name: "TMPDIR", value: "/workspaces/.tmp"},
}

// TemplateProvisioner ensures a Substrate ActorTemplate for a custom
// ax-factory-runner image so unmodified ax-server instances boot
// /usr/local/bin/ax-factory-runner as PID 1 instead of mounting the stock
// ax-runner-volume binary.
type TemplateProvisioner interface {
	EnsureRunnerTemplate(ctx context.Context, atespace, image, cpuLimit, memLimit string) (string, error)
}

// Config configures the Sandbox-to-AX Reconciler.
type Config struct {
	// Namespace limits the informer watch to a single namespace. Empty watches all namespaces.
	Namespace string
	// DefaultAtespace is the AX atespace used when a Sandbox omits ax.google.com/atespace.
	DefaultAtespace string
	// DefaultImage is the digest-pinned (@sha256:...) AX runner image used when no
	// Workspace, AteTemplate, or ax.google.com/image override is set.
	DefaultImage string
	// DefaultAteTemplate is an optional pre-created Substrate ActorTemplate name
	// used when a Sandbox binds no Workspace and sets no image/template override.
	DefaultAteTemplate string
	// DefaultWorkspace is an optional pre-warmed AX Workspace name bound by default.
	DefaultWorkspace string
	// DefaultGateway is an optional AX Gateway name bound by default.
	DefaultGateway string
	// TemplateProvisioner, when set, provisions content-addressed Substrate
	// ActorTemplates for resolved runner images and references them via
	// Task.spec.profile.ateTemplate.
	TemplateProvisioner TemplateProvisioner
	// ResyncPeriod is the informer resync period. Zero defaults to 15s.
	ResyncPeriod time.Duration
	// RequeueInterval is the polling delay while a Task is in a transitional state.
	// Zero defaults to 2s.
	RequeueInterval time.Duration
	// CapacityBackoff is the requeue delay when ResumeTask hits capacity saturation.
	// Zero defaults to 5s.
	CapacityBackoff time.Duration
	// Workers is the number of concurrent reconcile workers. Zero defaults to 2.
	Workers int
	// Logger is the structured logger. Nil defaults to slog.Default().
	Logger *slog.Logger
	// Now overrides the clock for condition timestamps in tests.
	Now func() time.Time
}

// Result instructs the controller loop whether and how to requeue a Sandbox key.
type Result struct {
	// RequeueAfter requests a delayed requeue after the given duration.
	RequeueAfter time.Duration
	// RateLimit instructs the workqueue to apply exponential backoff rather than
	// forgetting the key's retry count.
	RateLimit bool
}

// Reconciler translates Kubernetes agents.x-k8s.io/v1alpha1 Sandbox CRs into AX Tasks.
type Reconciler struct {
	kube dynamic.Interface
	ax   v1alpha1.AXClient
	cfg  Config
	log  *slog.Logger
	now  func() time.Time
}

// NewReconciler constructs a Reconciler with default timings applied.
func NewReconciler(kube dynamic.Interface, ax v1alpha1.AXClient, cfg Config) *Reconciler {
	if cfg.DefaultAtespace == "" {
		cfg.DefaultAtespace = v1alpha1.DefaultAtespace
	}
	if cfg.ResyncPeriod <= 0 {
		cfg.ResyncPeriod = defaultResyncPeriod
	}
	if cfg.RequeueInterval <= 0 {
		cfg.RequeueInterval = defaultRequeueInterval
	}
	if cfg.CapacityBackoff <= 0 {
		cfg.CapacityBackoff = defaultCapacityBackoff
	}
	if cfg.Workers <= 0 {
		cfg.Workers = defaultWorkers
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Reconciler{
		kube: kube,
		ax:   ax,
		cfg:  cfg,
		log:  logger,
		now:  nowFn,
	}
}

// Run watches Sandbox resources using a dynamic informer and processes updates
// via a rate-limited workqueue until ctx is cancelled.
func (r *Reconciler) Run(ctx context.Context) error {
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(
		r.kube,
		r.cfg.ResyncPeriod,
		r.cfg.Namespace,
		nil,
	)
	informer := factory.ForResource(SandboxGVR).Informer()
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())

	enqueue := func(obj any) {
		key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
		if err != nil {
			r.log.Error("failed to compute queue key", "error", err)
			return
		}
		queue.Add(key)
	}

	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    enqueue,
		UpdateFunc: func(_, newObj any) { enqueue(newObj) },
		DeleteFunc: enqueue,
	}); err != nil {
		return fmt.Errorf("registering informer handlers: %w", err)
	}

	factory.Start(ctx.Done())
	r.log.Info("waiting for Sandbox informer cache sync", "namespace", r.cfg.Namespace)
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		queue.ShutDown()
		if ctx.Err() != nil {
			return nil
		}
		return errors.New("timed out waiting for Sandbox informer cache sync")
	}
	r.log.Info("Sandbox controller started", "namespace", r.cfg.Namespace, "atespace", r.cfg.DefaultAtespace, "workers", r.cfg.Workers)

	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r.processNextItem(ctx, queue) {
			}
		}()
	}

	<-ctx.Done()
	r.log.Info("shutting down Sandbox controller")
	queue.ShutDown()
	wg.Wait()
	return nil
}

func (r *Reconciler) processNextItem(ctx context.Context, queue workqueue.TypedRateLimitingInterface[string]) bool {
	key, shutdown := queue.Get()
	if shutdown {
		return false
	}
	defer queue.Done(key)

	ns, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		r.log.Error("invalid queue key", "key", key, "error", err)
		queue.Forget(key)
		return true
	}

	res, err := r.Reconcile(ctx, ns, name)
	switch {
	case err != nil:
		r.log.Error("reconcile failed", "namespace", ns, "sandbox", name, "error", err)
		queue.AddRateLimited(key)
	case res.RateLimit:
		queue.AddRateLimited(key)
	case res.RequeueAfter > 0:
		queue.Forget(key)
		queue.AddAfter(key, res.RequeueAfter)
	default:
		queue.Forget(key)
	}
	return true
}

// Reconcile drives a single Sandbox CR toward its desired AX Task state.
func (r *Reconciler) Reconcile(ctx context.Context, namespace, name string) (Result, error) {
	client := r.kube.Resource(SandboxGVR).Namespace(namespace)
	sb, err := client.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return Result{}, nil
	}
	if err != nil {
		return Result{}, fmt.Errorf("getting sandbox %s/%s: %w", namespace, name, err)
	}

	ann := sb.GetAnnotations()
	atespace := firstNonEmpty(strings.TrimSpace(ann[AnnotationAtespace]), r.cfg.DefaultAtespace)
	taskName := firstNonEmpty(strings.TrimSpace(ann[AnnotationTask]), TaskName(namespace, name))

	if sb.GetDeletionTimestamp() != nil {
		return r.reconcileDelete(ctx, client, sb, atespace, taskName)
	}

	sb, err = r.ensureFinalizer(ctx, client, sb)
	if err != nil {
		return Result{}, err
	}

	podInfo := extractPodTemplateInfo(sb)
	if len(podInfo.warnings) > 0 {
		r.log.Warn("sandbox podTemplate contains fields not mapped to AX",
			"namespace", namespace, "sandbox", name, "warnings", podInfo.warnings)
	}

	replicas := desiredReplicas(sb)
	if replicas == 0 {
		return r.reconcileSuspended(ctx, client, sb, atespace, taskName, podInfo.warnings)
	}
	return r.reconcileRunning(ctx, client, sb, atespace, taskName, podInfo)
}

func (r *Reconciler) reconcileDelete(
	ctx context.Context,
	client dynamic.ResourceInterface,
	sb *unstructured.Unstructured,
	atespace, taskName string,
) (Result, error) {
	finalizers := sb.GetFinalizers()
	if !slices.Contains(finalizers, FinalizerTaskCleanup) {
		return Result{}, nil
	}

	_, err := r.ax.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{
		Atespace: atespace,
		Name:     taskName,
	})
	if err != nil && status.Code(err) != codes.NotFound {
		return Result{}, fmt.Errorf("deleting AX task %s/%s: %w", atespace, taskName, err)
	}

	filtered := make([]string, 0, len(finalizers))
	for _, f := range finalizers {
		if f != FinalizerTaskCleanup {
			filtered = append(filtered, f)
		}
	}
	sbCopy := sb.DeepCopy()
	sbCopy.SetFinalizers(filtered)
	if _, err := client.Update(ctx, sbCopy, metav1.UpdateOptions{}); err != nil {
		return Result{}, fmt.Errorf("removing finalizer from sandbox %s/%s: %w", sb.GetNamespace(), sb.GetName(), err)
	}
	r.log.Info("deleted AX task and cleared sandbox finalizer",
		"namespace", sb.GetNamespace(), "sandbox", sb.GetName(), "atespace", atespace, "task", taskName)
	return Result{}, nil
}

func (r *Reconciler) ensureFinalizer(
	ctx context.Context,
	client dynamic.ResourceInterface,
	sb *unstructured.Unstructured,
) (*unstructured.Unstructured, error) {
	finalizers := sb.GetFinalizers()
	if slices.Contains(finalizers, FinalizerTaskCleanup) {
		return sb, nil
	}
	sbCopy := sb.DeepCopy()
	sbCopy.SetFinalizers(append(slices.Clone(finalizers), FinalizerTaskCleanup))
	updated, err := client.Update(ctx, sbCopy, metav1.UpdateOptions{})
	if err != nil {
		return nil, fmt.Errorf("adding finalizer to sandbox %s/%s: %w", sb.GetNamespace(), sb.GetName(), err)
	}
	return updated, nil
}

func (r *Reconciler) reconcileRunning(
	ctx context.Context,
	client dynamic.ResourceInterface,
	sb *unstructured.Unstructured,
	atespace, taskName string,
	podInfo podTemplateInfo,
) (Result, error) {
	task, err := r.ax.GetTask(ctx, &v1alpha1.GetTaskRequest{
		Atespace: atespace,
		Name:     taskName,
	})
	if status.Code(err) == codes.NotFound {
		desired, berr := r.buildTask(ctx, sb, atespace, taskName, podInfo)
		if berr != nil {
			sb, _ = r.syncAnnotations(ctx, client, sb, atespace, taskName, "", "ERROR", podInfo.warnings)
			_, _ = r.syncStatus(ctx, client, sb, 0, "False", "InvalidConfiguration", berr.Error())
			return Result{}, berr
		}
		task, err = r.ax.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: desired})
		if isAlreadyExistsErr(err) {
			task, err = r.ax.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: atespace, Name: taskName})
		}
		if err != nil {
			_, _ = r.syncStatus(ctx, client, sb, 0, "False", "CreateFailed", err.Error())
			return Result{}, fmt.Errorf("creating AX task %s/%s: %w", atespace, taskName, err)
		}
		r.log.Info("created AX task for sandbox",
			"namespace", sb.GetNamespace(), "sandbox", sb.GetName(), "atespace", atespace, "task", taskName)

		resumed, rerr := r.ax.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: atespace, Name: taskName})
		if rerr != nil {
			return r.handleResumeError(ctx, client, sb, task, atespace, taskName, podInfo.warnings, rerr)
		}
		task = resumed
	} else if err != nil {
		return Result{}, fmt.Errorf("getting AX task %s/%s: %w", atespace, taskName, err)
	} else if task.GetStatus().GetState() == v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		resumed, rerr := r.ax.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: atespace, Name: taskName})
		if rerr != nil {
			return r.handleResumeError(ctx, client, sb, task, atespace, taskName, podInfo.warnings, rerr)
		}
		task = resumed
	}

	state := task.GetStatus().GetState()
	stateStr := FormatTaskState(state)
	actor := task.GetStatus().GetActor()

	sb, err = r.syncAnnotations(ctx, client, sb, atespace, taskName, actor, stateStr, podInfo.warnings)
	if err != nil {
		return Result{}, err
	}

	statusReplicas := int64(0)
	readyStatus := "False"
	reason := stateToReason(state)
	message := fmt.Sprintf("AX task %s/%s is %s", atespace, taskName, stateStr)
	if state == v1alpha1.TaskState_TASK_STATE_RUNNING {
		statusReplicas = 1
		readyStatus = "True"
		reason = "Ready"
	}

	if _, err := r.syncStatus(ctx, client, sb, statusReplicas, readyStatus, reason, message); err != nil {
		return Result{}, err
	}

	switch state {
	case v1alpha1.TaskState_TASK_STATE_RESUMING,
		v1alpha1.TaskState_TASK_STATE_SUSPENDING,
		v1alpha1.TaskState_TASK_STATE_UNSPECIFIED,
		v1alpha1.TaskState_TASK_STATE_REVERTING,
		v1alpha1.TaskState_TASK_STATE_SUSPENDED:
		return Result{RequeueAfter: r.cfg.RequeueInterval}, nil
	default:
		return Result{}, nil
	}
}

func (r *Reconciler) handleResumeError(
	ctx context.Context,
	client dynamic.ResourceInterface,
	sb *unstructured.Unstructured,
	task *v1alpha1.Task,
	atespace, taskName string,
	warnings []string,
	rerr error,
) (Result, error) {
	actor := task.GetStatus().GetActor()
	if isCapacityError(rerr) {
		r.log.Warn("AX capacity saturated while resuming task; backing off",
			"namespace", sb.GetNamespace(), "sandbox", sb.GetName(),
			"atespace", atespace, "task", taskName, "error", rerr)
		var err error
		sb, err = r.syncAnnotations(ctx, client, sb, atespace, taskName, actor, StateWaitingCapacity, warnings)
		if err != nil {
			return Result{}, err
		}
		msg := fmt.Sprintf("Waiting for Substrate capacity to resume AX task %s/%s: %v", atespace, taskName, rerr)
		if _, err := r.syncStatus(ctx, client, sb, 0, "False", "WaitingCapacity", msg); err != nil {
			return Result{}, err
		}
		return Result{RequeueAfter: r.cfg.CapacityBackoff, RateLimit: true}, nil
	}

	stateStr := FormatTaskState(task.GetStatus().GetState())
	sb, _ = r.syncAnnotations(ctx, client, sb, atespace, taskName, actor, stateStr, warnings)
	_, _ = r.syncStatus(ctx, client, sb, 0, "False", "ResumeFailed", rerr.Error())
	return Result{}, fmt.Errorf("resuming AX task %s/%s: %w", atespace, taskName, rerr)
}

func (r *Reconciler) reconcileSuspended(
	ctx context.Context,
	client dynamic.ResourceInterface,
	sb *unstructured.Unstructured,
	atespace, taskName string,
	warnings []string,
) (Result, error) {
	task, err := r.ax.GetTask(ctx, &v1alpha1.GetTaskRequest{
		Atespace: atespace,
		Name:     taskName,
	})
	if status.Code(err) == codes.NotFound {
		sb, err = r.syncAnnotations(ctx, client, sb, atespace, taskName, "", "SUSPENDED", warnings)
		if err != nil {
			return Result{}, err
		}
		if _, err := r.syncStatus(ctx, client, sb, 0, "False", "Suspended", "Sandbox replicas is 0; AX task not created"); err != nil {
			return Result{}, err
		}
		return Result{}, nil
	}
	if err != nil {
		return Result{}, fmt.Errorf("getting AX task %s/%s: %w", atespace, taskName, err)
	}

	state := task.GetStatus().GetState()
	if state == v1alpha1.TaskState_TASK_STATE_RUNNING || state == v1alpha1.TaskState_TASK_STATE_RESUMING {
		suspended, serr := r.ax.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{
			Atespace: atespace,
			Name:     taskName,
		})
		if serr != nil {
			return Result{}, fmt.Errorf("suspending AX task %s/%s: %w", atespace, taskName, serr)
		}
		task = suspended
		state = task.GetStatus().GetState()
	}

	stateStr := FormatTaskState(state)
	actor := task.GetStatus().GetActor()
	sb, err = r.syncAnnotations(ctx, client, sb, atespace, taskName, actor, stateStr, warnings)
	if err != nil {
		return Result{}, err
	}

	reason := "Suspended"
	if state == v1alpha1.TaskState_TASK_STATE_SUSPENDING {
		reason = "Suspending"
	}
	msg := fmt.Sprintf("Sandbox replicas is 0; AX task %s/%s is %s", atespace, taskName, stateStr)
	if _, err := r.syncStatus(ctx, client, sb, 0, "False", reason, msg); err != nil {
		return Result{}, err
	}

	if state == v1alpha1.TaskState_TASK_STATE_SUSPENDING {
		return Result{RequeueAfter: r.cfg.RequeueInterval}, nil
	}
	return Result{}, nil
}

func (r *Reconciler) buildTask(
	ctx context.Context,
	sb *unstructured.Unstructured,
	atespace, taskName string,
	podInfo podTemplateInfo,
) (*v1alpha1.Task, error) {
	ann := sb.GetAnnotations()
	workspaceName := firstNonEmpty(strings.TrimSpace(ann[AnnotationWorkspace]), r.cfg.DefaultWorkspace)
	gatewayName := firstNonEmpty(strings.TrimSpace(ann[AnnotationGateway]), r.cfg.DefaultGateway)
	imageOverride := strings.TrimSpace(ann[AnnotationImage])
	templateOverride := strings.TrimSpace(ann[AnnotationAteTemplate])

	spec := &v1alpha1.TaskSpec{
		Debug: true,
		Env:   mergeFactoryEnv(podInfo.env),
	}

	if workspaceName != "" {
		spec.Workspace = &v1alpha1.WorkspaceRef{
			Name: workspaceName,
			Path: v1alpha1.DefaultWorkspacePath,
		}
	}
	if gatewayName != "" {
		spec.Gateway = &v1alpha1.GatewayRef{
			Name: gatewayName,
		}
	}

	// Omit Profile when binding a Workspace (unless ax.google.com/image or
	// ax.google.com/ate-template is explicitly set) so AX inherits
	// Workspace.spec.profile and hits its pre-warmed snapshot.
	var resolvedImage string
	switch {
	case templateOverride != "":
		spec.Profile = &v1alpha1.Profile{
			AteTemplate: &v1alpha1.ObjectRef{
				Name:     templateOverride,
				Atespace: atespace,
			},
		}
	case workspaceName != "" && imageOverride == "":
		// Inherit Workspace.spec.profile.
	case imageOverride == "" && r.cfg.DefaultAteTemplate != "":
		spec.Profile = &v1alpha1.Profile{
			AteTemplate: &v1alpha1.ObjectRef{
				Name:     r.cfg.DefaultAteTemplate,
				Atespace: atespace,
			},
		}
	default:
		resolvedImage = resolveImage(imageOverride, r.cfg.DefaultImage, podInfo.image)
		if resolvedImage == "" {
			return nil, fmt.Errorf("no digest-pinned AX image available (set %s, --default-image, --default-ate-template, or %s)", AnnotationImage, AnnotationWorkspace)
		}
		if !strings.Contains(resolvedImage, "@sha256:") {
			return nil, fmt.Errorf("AX image %q must be digest-pinned (@sha256:...)", resolvedImage)
		}
		if r.cfg.TemplateProvisioner != nil {
			tplName, err := r.cfg.TemplateProvisioner.EnsureRunnerTemplate(ctx, atespace, resolvedImage, podInfo.cpuLimit, podInfo.memLimit)
			if err != nil {
				return nil, fmt.Errorf("provisioning Substrate ActorTemplate for %s: %w", resolvedImage, err)
			}
			spec.Profile = &v1alpha1.Profile{
				AteTemplate: &v1alpha1.ObjectRef{
					Name:     tplName,
					Atespace: atespace,
				},
			}
		} else {
			profile := &v1alpha1.Profile{Image: resolvedImage}
			if podInfo.cpuLimit != "" || podInfo.memLimit != "" {
				profile.Resources = &v1alpha1.ResourcesSpec{
					Limits: &v1alpha1.ResourceList{
						Cpu:    podInfo.cpuLimit,
						Memory: podInfo.memLimit,
					},
				}
			}
			spec.Profile = profile
		}
	}

	spec.Commands = resolveCommands(podInfo.commands, resolvedImage)

	labels := sanitizeTaskLabels(sb.GetLabels())
	labels[LabelSandboxNamespace] = sb.GetNamespace()
	labels[LabelSandboxName] = sb.GetName()

	return &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     taskName,
			Atespace: atespace,
			Labels:   labels,
		},
		Spec: spec,
	}, nil
}

func (r *Reconciler) syncAnnotations(
	ctx context.Context,
	client dynamic.ResourceInterface,
	sb *unstructured.Unstructured,
	atespace, taskName, actor, state string,
	warnings []string,
) (*unstructured.Unstructured, error) {
	desired := map[string]string{
		AnnotationAtespace: atespace,
		AnnotationTask:     taskName,
		AnnotationState:    state,
	}
	if actor != "" {
		desired[AnnotationActor] = actor
		desired[AnnotationTarget] = atespace + "/" + actor
	}
	if len(warnings) > 0 {
		desired[AnnotationWarnings] = strings.Join(warnings, "; ")
	}

	existing := sb.GetAnnotations()
	changed := false
	for k, v := range desired {
		if existing[k] != v {
			changed = true
			break
		}
	}
	if len(warnings) == 0 && existing[AnnotationWarnings] != "" {
		changed = true
	}
	if !changed {
		return sb, nil
	}

	sbCopy := sb.DeepCopy()
	ann := sbCopy.GetAnnotations()
	if ann == nil {
		ann = make(map[string]string, len(desired))
	}
	for k, v := range desired {
		ann[k] = v
	}
	if len(warnings) == 0 {
		delete(ann, AnnotationWarnings)
	}
	sbCopy.SetAnnotations(ann)

	updated, err := client.Update(ctx, sbCopy, metav1.UpdateOptions{})
	if err != nil {
		return nil, fmt.Errorf("updating annotations on sandbox %s/%s: %w", sb.GetNamespace(), sb.GetName(), err)
	}
	return updated, nil
}

func (r *Reconciler) syncStatus(
	ctx context.Context,
	client dynamic.ResourceInterface,
	sb *unstructured.Unstructured,
	replicas int64,
	readyStatus, reason, message string,
) (*unstructured.Unstructured, error) {
	curReplicas, hasReplicas, _ := unstructured.NestedInt64(sb.Object, "status", "replicas")
	curConds, _, _ := unstructured.NestedSlice(sb.Object, "status", "conditions")

	var existingReady map[string]any
	otherConds := make([]any, 0, len(curConds))
	for _, raw := range curConds {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if t, _ := m["type"].(string); t == ConditionTypeReady {
			existingReady = m
			continue
		}
		otherConds = append(otherConds, m)
	}

	gen := sb.GetGeneration()
	lastTransition := r.now().UTC().Format(time.RFC3339)
	if existingReady != nil {
		prevStatus, _ := existingReady["status"].(string)
		prevReason, _ := existingReady["reason"].(string)
		prevMessage, _ := existingReady["message"].(string)
		prevTransition, _ := existingReady["lastTransitionTime"].(string)
		prevGen, hasGen := toInt64(existingReady["observedGeneration"])
		if prevStatus == readyStatus && prevTransition != "" {
			lastTransition = prevTransition
		}
		if hasReplicas && curReplicas == replicas &&
			prevStatus == readyStatus &&
			prevReason == reason &&
			prevMessage == message &&
			hasGen && prevGen == gen {
			return sb, nil
		}
	}

	readyCond := map[string]any{
		"type":               ConditionTypeReady,
		"status":             readyStatus,
		"reason":             reason,
		"message":            message,
		"observedGeneration": gen,
		"lastTransitionTime": lastTransition,
	}
	newConds := append(otherConds, readyCond)

	sbCopy := sb.DeepCopy()
	if err := unstructured.SetNestedField(sbCopy.Object, replicas, "status", "replicas"); err != nil {
		return nil, fmt.Errorf("setting status.replicas: %w", err)
	}
	if err := unstructured.SetNestedSlice(sbCopy.Object, newConds, "status", "conditions"); err != nil {
		return nil, fmt.Errorf("setting status.conditions: %w", err)
	}

	updated, err := client.UpdateStatus(ctx, sbCopy, metav1.UpdateOptions{})
	if err != nil {
		return nil, fmt.Errorf("updating status on sandbox %s/%s: %w", sb.GetNamespace(), sb.GetName(), err)
	}
	return updated, nil
}

type podTemplateInfo struct {
	image    string
	commands []string
	env      []*v1alpha1.EnvVar
	cpuLimit string
	memLimit string
	warnings []string
}

func extractPodTemplateInfo(sb *unstructured.Unstructured) podTemplateInfo {
	var info podTemplateInfo
	podSpec, found, _ := unstructured.NestedMap(sb.Object, "spec", "podTemplate", "spec")
	if !found || podSpec == nil {
		return info
	}

	if volumes, ok, _ := unstructured.NestedSlice(podSpec, "volumes"); ok {
		for _, rawVol := range volumes {
			vol, ok := rawVol.(map[string]any)
			if !ok {
				continue
			}
			volName, _ := vol["name"].(string)
			if sec, hasSec := vol["secret"].(map[string]any); hasSec {
				secName, _ := sec["secretName"].(string)
				info.warnings = append(info.warnings, fmt.Sprintf("secret volume %q (secret=%q) is not mounted in AX", volName, secName))
				continue
			}
			info.warnings = append(info.warnings, fmt.Sprintf("volume %q is not mounted in AX", volName))
		}
	}

	containers, ok, _ := unstructured.NestedSlice(podSpec, "containers")
	if !ok || len(containers) == 0 {
		return info
	}

	container := selectContainer(containers)
	if container == nil {
		return info
	}

	info.image, _ = container["image"].(string)
	cmd := stringSliceField(container, "command")
	args := stringSliceField(container, "args")
	info.commands = append(cmd, args...)

	if envFrom, ok, _ := unstructured.NestedSlice(container, "envFrom"); ok && len(envFrom) > 0 {
		info.warnings = append(info.warnings, "container envFrom is not supported in AX")
	}

	if envSlice, ok, _ := unstructured.NestedSlice(container, "env"); ok {
		for _, rawEnv := range envSlice {
			em, ok := rawEnv.(map[string]any)
			if !ok {
				continue
			}
			name, _ := em["name"].(string)
			if name == "" {
				continue
			}
			if vf, hasVF := em["valueFrom"]; hasVF && vf != nil {
				info.warnings = append(info.warnings, fmt.Sprintf("env %q uses unsupported valueFrom", name))
				continue
			}
			val, _ := em["value"].(string)
			info.env = append(info.env, &v1alpha1.EnvVar{Name: name, Value: val})
		}
	}

	if limits, ok, _ := unstructured.NestedMap(container, "resources", "limits"); ok {
		if cpu, ok := limits["cpu"].(string); ok {
			info.cpuLimit = strings.TrimSpace(cpu)
		}
		if mem, ok := limits["memory"].(string); ok {
			info.memLimit = strings.TrimSpace(mem)
		}
	}

	return info
}

func selectContainer(containers []any) map[string]any {
	var first map[string]any
	for _, raw := range containers {
		c, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if first == nil {
			first = c
		}
		if name, _ := c["name"].(string); name == "sandbox" {
			return c
		}
	}
	return first
}

func stringSliceField(m map[string]any, key string) []string {
	raw, ok := m[key].([]any)
	if !ok || len(raw) == 0 {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func mergeFactoryEnv(containerEnv []*v1alpha1.EnvVar) []*v1alpha1.EnvVar {
	out := make([]*v1alpha1.EnvVar, 0, len(containerEnv)+len(defaultFactoryEnv))
	seen := make(map[string]bool, len(containerEnv))
	for _, e := range containerEnv {
		if e == nil || e.Name == "" {
			continue
		}
		seen[e.Name] = true
		out = append(out, &v1alpha1.EnvVar{Name: e.Name, Value: e.Value})
	}
	for _, def := range defaultFactoryEnv {
		if !seen[def.name] {
			out = append(out, &v1alpha1.EnvVar{Name: def.name, Value: def.value})
		}
	}
	return out
}

func resolveImage(override, defaultImage, containerImage string) string {
	if override != "" {
		return override
	}
	if defaultImage != "" {
		return defaultImage
	}
	if strings.Contains(containerImage, "@sha256:") {
		return containerImage
	}
	return ""
}

func resolveCommands(commands []string, resolvedImage string) []string {
	if len(commands) == 0 {
		return []string{"factory", "daemon"}
	}
	if isFactoryDaemonCommand(commands) {
		return []string{"factory", "daemon"}
	}
	if strings.Contains(resolvedImage, "ax-factory-runner") && filepath.Base(commands[0]) == "tini" {
		return []string{"factory", "daemon"}
	}
	return slices.Clone(commands)
}

func isFactoryDaemonCommand(commands []string) bool {
	if len(commands) == 0 {
		return false
	}
	joined := strings.Join(commands, " ")
	if strings.Contains(joined, "factory daemon") || strings.Contains(joined, "/factory daemon") {
		return true
	}
	if filepath.Base(commands[0]) == "tini" {
		return true
	}
	return false
}

func sanitizeTaskLabels(in map[string]string) map[string]string {
	out := make(map[string]string, len(in)+2)
	for k, v := range in {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		v = strings.TrimSpace(v)
		if len(v) > maxTaskNameLength {
			v = v[:maxTaskNameLength]
		}
		out[k] = v
	}
	return out
}

func desiredReplicas(sb *unstructured.Unstructured) int64 {
	val, found, _ := unstructured.NestedFieldNoCopy(sb.Object, "spec", "replicas")
	if !found || val == nil {
		return 1
	}
	if n, ok := toInt64(val); ok {
		if n < 0 {
			return 0
		}
		return n
	}
	return 1
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case int:
		return int64(n), true
	case float64:
		return int64(n), true
	default:
		return 0, false
	}
}

func isCapacityError(err error) bool {
	code := status.Code(err)
	return code == codes.Unavailable || code == codes.ResourceExhausted
}

func isAlreadyExistsErr(err error) bool {
	if err == nil {
		return false
	}
	code := status.Code(err)
	if code == codes.AlreadyExists {
		return true
	}
	return code == codes.FailedPrecondition && strings.Contains(strings.ToLower(err.Error()), "already exists")
}

func stateToReason(state v1alpha1.TaskState) string {
	switch state {
	case v1alpha1.TaskState_TASK_STATE_RUNNING:
		return "Ready"
	case v1alpha1.TaskState_TASK_STATE_RESUMING:
		return "Resuming"
	case v1alpha1.TaskState_TASK_STATE_SUSPENDING:
		return "Suspending"
	case v1alpha1.TaskState_TASK_STATE_SUSPENDED:
		return "Suspended"
	case v1alpha1.TaskState_TASK_STATE_CRASHED:
		return "Crashed"
	case v1alpha1.TaskState_TASK_STATE_DELETING:
		return "Deleting"
	case v1alpha1.TaskState_TASK_STATE_REVERTING:
		return "Reverting"
	default:
		return "Unknown"
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
