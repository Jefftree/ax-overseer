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

// Package substrate provisions content-addressed Agent Substrate ActorTemplates
// for custom ax-factory-runner images so unmodified ax-server instances boot
// /usr/local/bin/ax-factory-runner as PID 1 via spec.profile.ateTemplate
// instead of mounting the stock ax-runner-volume binary.
package substrate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
)

const (
	// DefaultCPUMillicores is the default CPU limit for ax-factory-runner ActorTemplates.
	DefaultCPUMillicores int64 = 1000
	// DefaultMemoryBytes is the default memory limit (1 GiB) for ax-factory-runner ActorTemplates.
	DefaultMemoryBytes int64 = 1 << 30
	// DefaultRunnerCommand is the custom runner entrypoint inside ax-factory-runner images.
	DefaultRunnerCommand = "/usr/local/bin/ax-factory-runner"

	ateSystemNamespace   = "ate-system"
	ateAPIService        = "api"
	ateAPIPort           = 443
	ateAPIAuthority      = "api.ate-system.svc"
	ateAPIEndpoint       = "api.ate-system.svc.cluster.local:443"
	serviceDNSSignerName = "servicedns.podcert.ate.dev/identity"
	liveBundleSelector   = "podcert.ate.dev/canarying=live"
	defaultTokenFile     = "/var/run/secrets/ateapi/token"
	defaultCAFile        = "/run/servicedns-ca/trust-bundle.pem"
	defaultAXNamespace   = "ax-system"
	defaultAXSA          = "ax-server"
)

// TemplateName returns a deterministic RFC-1123 ActorTemplate name for the
// given ax-factory-runner image and resource limits.
func TemplateName(image string, cpuMillicores, memoryBytes int64) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s\x00%s\x00%d\x00%d\x00%s",
		image,
		DefaultRunnerCommand,
		cpuMillicores,
		memoryBytes,
		ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS.String(),
	)
	sum := h.Sum(nil)
	return "ov-factory-" + hex.EncodeToString(sum[:8])
}

// ParseLimits parses optional Kubernetes CPU/memory quantity strings, falling
// back to DefaultCPUMillicores and DefaultMemoryBytes when empty.
func ParseLimits(cpuLimit, memLimit string) (cpuMillicores, memoryBytes int64, err error) {
	cpuMillicores = DefaultCPUMillicores
	if s := strings.TrimSpace(cpuLimit); s != "" {
		q, err := resource.ParseQuantity(s)
		if err != nil {
			return 0, 0, fmt.Errorf("parsing cpu limit %q: %w", s, err)
		}
		if q.MilliValue() <= 0 {
			return 0, 0, fmt.Errorf("cpu limit %q must be positive", s)
		}
		cpuMillicores = q.MilliValue()
	}

	memoryBytes = DefaultMemoryBytes
	if s := strings.TrimSpace(memLimit); s != "" {
		q, err := resource.ParseQuantity(s)
		if err != nil {
			return 0, 0, fmt.Errorf("parsing memory limit %q: %w", s, err)
		}
		if q.Value() <= 0 {
			return 0, 0, fmt.Errorf("memory limit %q must be positive", s)
		}
		memoryBytes = q.Value()
	}

	return cpuMillicores, memoryBytes, nil
}

// BuildRunnerTemplate constructs a Substrate ActorTemplate that boots
// /usr/local/bin/ax-factory-runner directly from image without mounting AX's
// stock ax-runner-volume binary.
func BuildRunnerTemplate(atespace, name, image string, cpuMillicores, memoryBytes int64) *ateapipb.ActorTemplate {
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	if cpuMillicores <= 0 {
		cpuMillicores = DefaultCPUMillicores
	}
	if memoryBytes <= 0 {
		memoryBytes = DefaultMemoryBytes
	}
	trustBundleDir, trustBundleFile := path.Split(v1alpha1.EgressTrustBundlePath)

	return &ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{
			Name:     name,
			Atespace: atespace,
		},
		Containers: []*ateapipb.Container{{
			Name:    "guest",
			Image:   image,
			Command: []string{DefaultRunnerCommand},
			WakeupProbe: &ateapipb.WakeupProbe{
				HttpGet: &ateapipb.HttpGetAction{
					Path: "/readyz",
					Port: 80,
				},
			},
			SecurityContext: &ateapipb.SecurityContext{
				Capabilities: &ateapipb.Capabilities{
					Add: []string{"SETUID", "SETGID", "CHOWN"},
				},
			},
			VolumeMounts: []*ateapipb.VolumeMount{{
				Name:      "workspace",
				MountPath: v1alpha1.DefaultWorkspacePath,
			}, {
				Name:      "egress-trust-bundle",
				MountPath: path.Clean(trustBundleDir),
			}},
		}},
		Volumes: []*ateapipb.Volume{{
			Name:       "workspace",
			DurableDir: &ateapipb.DurableDirVolumeSource{},
		}, {
			Name: "egress-trust-bundle",
			SystemInfo: &ateapipb.SystemInfoVolumeSource{
				DataSources: []*ateapipb.SystemInfoDataSource{{
					TrustBundle: &ateapipb.TrustBundleDataSource{
						Names: []string{"egress-mitm.ate.dev", "system-roots.ate.dev"},
						Path:  trustBundleFile,
					},
				}},
			},
		}},
		SnapshotConfig: &ateapipb.SnapshotConfig{
			PreferredFidelity: ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		},
		Resources: &ateapipb.ResourceRequirements{
			Limits: &ateapipb.Resources{
				CpuMillicores: cpuMillicores,
				MemoryBytes:   memoryBytes,
			},
		},
	}
}

// Provisioner ensures Substrate ActorTemplates for ax-factory-runner images.
type Provisioner struct {
	control ateapipb.ControlClient
	cleanup func()

	mu      sync.Mutex
	ensured map[string]bool
}

// NewProvisionerWithClient wraps an existing Substrate ControlClient (primarily for tests).
func NewProvisionerWithClient(control ateapipb.ControlClient) *Provisioner {
	return &Provisioner{
		control: control,
		ensured: make(map[string]bool),
	}
}

// DialProvisioner connects to Agent Substrate's Control API, either directly
// in-cluster (when token & CA files are mounted) or out-of-cluster via a
// client-go port-forward to ate-system/svc/api:443 with a TokenRequest minted
// for ax-system/ax-server.
func DialProvisioner(ctx context.Context, restCfg *rest.Config, inCluster bool) (*Provisioner, error) {
	if inCluster {
		if p, err := dialInCluster(); err == nil {
			return p, nil
		}
	}
	if restCfg == nil {
		return nil, fmt.Errorf("rest.Config is required to dial Substrate Control API out-of-cluster")
	}
	return dialOutOfCluster(ctx, restCfg)
}

func dialInCluster() (*Provisioner, error) {
	caBytes, err := os.ReadFile(defaultCAFile)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(defaultTokenFile); err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, fmt.Errorf("%s contains no valid CA certificates", defaultCAFile)
	}
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: ateAPIAuthority,
		RootCAs:    pool,
	}
	conn, err := grpc.NewClient(
		ateAPIEndpoint,
		grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)),
		grpc.WithAuthority(ateAPIAuthority),
		grpc.WithPerRPCCredentials(fileTokenCreds{path: defaultTokenFile}),
	)
	if err != nil {
		return nil, err
	}
	return &Provisioner{
		control: ateapipb.NewControlClient(conn),
		cleanup: func() { _ = conn.Close() },
		ensured: make(map[string]bool),
	}, nil
}

func dialOutOfCluster(ctx context.Context, restCfg *rest.Config) (*Provisioner, error) {
	cs, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("creating kubernetes clientset: %w", err)
	}
	dyn, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("creating kubernetes dynamic client: %w", err)
	}

	roots, err := fetchServiceDNSTrustPool(ctx, dyn)
	if err != nil {
		return nil, fmt.Errorf("loading servicedns trust bundle: %w", err)
	}

	localPort, stopForward, err := openAPIPortForward(ctx, restCfg, cs)
	if err != nil {
		return nil, err
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: ateAPIAuthority,
		RootCAs:    roots,
	}
	tokenCreds := &k8sTokenCreds{
		cs:        cs,
		namespace: firstNonEmpty(os.Getenv("AX_SYSTEM_NAMESPACE"), defaultAXNamespace),
		sa:        firstNonEmpty(os.Getenv("AX_SUBSTRATE_SA"), defaultAXSA),
		audience:  ateAPIAuthority,
	}
	// Eagerly verify we can mint a Substrate API token during startup.
	if _, err := tokenCreds.GetRequestMetadata(ctx); err != nil {
		stopForward()
		return nil, fmt.Errorf("minting Substrate API token: %w", err)
	}

	conn, err := grpc.NewClient(
		fmt.Sprintf("127.0.0.1:%d", localPort),
		grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)),
		grpc.WithAuthority(ateAPIAuthority),
		grpc.WithPerRPCCredentials(tokenCreds),
	)
	if err != nil {
		stopForward()
		return nil, fmt.Errorf("dialing Substrate Control API: %w", err)
	}

	return &Provisioner{
		control: ateapipb.NewControlClient(conn),
		cleanup: func() {
			_ = conn.Close()
			stopForward()
		},
		ensured: make(map[string]bool),
	}, nil
}

// Close closes the gRPC connection and stops any out-of-cluster port-forward.
func (p *Provisioner) Close() {
	if p != nil && p.cleanup != nil {
		p.cleanup()
	}
}

// EnsureRunnerTemplate ensures a content-addressed Substrate ActorTemplate exists
// for image and the optional CPU/memory limits, returning the template name.
func (p *Provisioner) EnsureRunnerTemplate(ctx context.Context, atespace, image, cpuLimit, memLimit string) (string, error) {
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	if !strings.Contains(image, "@sha256:") {
		return "", fmt.Errorf("runner image %q must be digest-pinned (@sha256:...)", image)
	}
	cpuMilli, memBytes, err := ParseLimits(cpuLimit, memLimit)
	if err != nil {
		return "", err
	}
	name := TemplateName(image, cpuMilli, memBytes)
	key := atespace + "/" + name

	p.mu.Lock()
	if p.ensured[key] {
		p.mu.Unlock()
		return name, nil
	}
	p.mu.Unlock()

	if err := p.ensureAtespace(ctx, atespace); err != nil {
		return "", err
	}

	_, err = p.control.GetActorTemplate(ctx, &ateapipb.GetActorTemplateRequest{
		ActorTemplate: &ateapipb.ObjectRef{
			Atespace: atespace,
			Name:     name,
		},
	})
	if err != nil {
		if status.Code(err) != codes.NotFound {
			return "", fmt.Errorf("getting ActorTemplate %s/%s: %w", atespace, name, err)
		}
		tmpl := BuildRunnerTemplate(atespace, name, image, cpuMilli, memBytes)
		if _, cerr := p.control.CreateActorTemplate(ctx, &ateapipb.CreateActorTemplateRequest{
			ActorTemplate: tmpl,
		}); cerr != nil && status.Code(cerr) != codes.AlreadyExists {
			return "", fmt.Errorf("creating ActorTemplate %s/%s: %w", atespace, name, cerr)
		}
	}

	p.mu.Lock()
	p.ensured[key] = true
	p.mu.Unlock()
	return name, nil
}

func (p *Provisioner) ensureAtespace(ctx context.Context, atespace string) error {
	_, err := p.control.CreateAtespace(ctx, &ateapipb.CreateAtespaceRequest{
		Atespace: &ateapipb.Atespace{
			Metadata: &ateapipb.ResourceMetadata{Name: atespace},
		},
	})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return fmt.Errorf("creating atespace %q: %w", atespace, err)
	}
	return nil
}

type fileTokenCreds struct {
	path string
}

func (f fileTokenCreds) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	b, err := os.ReadFile(f.path)
	if err != nil {
		return nil, err
	}
	return map[string]string{"authorization": "Bearer " + strings.TrimSpace(string(b))}, nil
}

func (fileTokenCreds) RequireTransportSecurity() bool { return true }

type k8sTokenCreds struct {
	cs        kubernetes.Interface
	namespace string
	sa        string
	audience  string

	mu        sync.Mutex
	token     string
	expiresAt time.Time
}

func (k *k8sTokenCreds) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	k.mu.Lock()
	if k.token != "" && time.Now().Add(5*time.Minute).Before(k.expiresAt) {
		tok := k.token
		k.mu.Unlock()
		return map[string]string{"authorization": "Bearer " + tok}, nil
	}
	k.mu.Unlock()

	exp := int64(3600)
	resp, err := k.cs.CoreV1().ServiceAccounts(k.namespace).CreateToken(
		ctx,
		k.sa,
		&authenticationv1.TokenRequest{
			Spec: authenticationv1.TokenRequestSpec{
				Audiences:         []string{k.audience},
				ExpirationSeconds: &exp,
			},
		},
		metav1.CreateOptions{},
	)
	if err != nil {
		return nil, fmt.Errorf("creating TokenRequest for %s/%s: %w", k.namespace, k.sa, err)
	}

	k.mu.Lock()
	k.token = resp.Status.Token
	k.expiresAt = resp.Status.ExpirationTimestamp.Time
	k.mu.Unlock()
	return map[string]string{"authorization": "Bearer " + resp.Status.Token}, nil
}

func (*k8sTokenCreds) RequireTransportSecurity() bool { return true }

func fetchServiceDNSTrustPool(ctx context.Context, dyn dynamic.Interface) (*x509.CertPool, error) {
	var list *unstructured.UnstructuredList
	var lastErr error
	for _, version := range []string{"v1", "v1beta1", "v1alpha1"} {
		gvr := schema.GroupVersionResource{Group: "certificates.k8s.io", Version: version, Resource: "clustertrustbundles"}
		var err error
		list, err = dyn.Resource(gvr).List(ctx, metav1.ListOptions{LabelSelector: liveBundleSelector})
		if err == nil {
			break
		}
		lastErr = err
	}
	if list == nil {
		return nil, fmt.Errorf("listing ClusterTrustBundles: %w", lastErr)
	}

	pool := x509.NewCertPool()
	found := false
	for i := range list.Items {
		item := &list.Items[i]
		signer, _, _ := unstructured.NestedString(item.Object, "spec", "signerName")
		if signer != serviceDNSSignerName {
			continue
		}
		bundle, _, _ := unstructured.NestedString(item.Object, "spec", "trustBundle")
		if !pool.AppendCertsFromPEM([]byte(bundle)) {
			return nil, fmt.Errorf("ClusterTrustBundle %q contains no valid certificates", item.GetName())
		}
		found = true
	}
	if !found {
		return nil, fmt.Errorf("no live ClusterTrustBundle found for signer %q", serviceDNSSignerName)
	}
	return pool, nil
}

func openAPIPortForward(ctx context.Context, cfg *rest.Config, cs kubernetes.Interface) (int, func(), error) {
	podName, remotePort, err := resolveAPIPod(ctx, cs)
	if err != nil {
		return 0, nil, err
	}
	req := cs.CoreV1().RESTClient().Post().Resource("pods").Namespace(ateSystemNamespace).Name(podName).SubResource("portforward")
	transport, upgrader, err := spdy.RoundTripperFor(cfg)
	if err != nil {
		return 0, nil, err
	}
	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, req.URL())
	if ws, err := portforward.NewSPDYOverWebsocketDialer(req.URL(), cfg); err == nil {
		dialer = portforward.NewFallbackDialer(ws, dialer, func(err error) bool {
			return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
		})
	}

	stop := make(chan struct{})
	ready := make(chan struct{})
	var stopOnce sync.Once
	closeFn := func() { stopOnce.Do(func() { close(stop) }) }

	var errOut bytes.Buffer
	fw, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"}, []string{fmt.Sprintf("0:%d", remotePort)}, stop, ready, io.Discard, &errOut)
	if err != nil {
		closeFn()
		return 0, nil, err
	}
	failed := make(chan error, 1)
	go func() {
		if ferr := fw.ForwardPorts(); ferr != nil {
			failed <- ferr
		}
	}()

	select {
	case <-ready:
	case ferr := <-failed:
		closeFn()
		return 0, nil, fmt.Errorf("port-forwarding to %s/%s: %w", ateSystemNamespace, podName, ferr)
	case <-ctx.Done():
		closeFn()
		return 0, nil, fmt.Errorf("port-forwarding to %s/%s: %w: %s", ateSystemNamespace, podName, ctx.Err(), strings.TrimSpace(errOut.String()))
	case <-time.After(30 * time.Second):
		closeFn()
		return 0, nil, fmt.Errorf("port-forwarding to %s/%s timed out: %s", ateSystemNamespace, podName, strings.TrimSpace(errOut.String()))
	}

	ports, err := fw.GetPorts()
	if err != nil || len(ports) == 0 {
		closeFn()
		return 0, nil, fmt.Errorf("port-forwarding to %s/%s returned no local port: %v", ateSystemNamespace, podName, err)
	}
	return int(ports[0].Local), closeFn, nil
}

func resolveAPIPod(ctx context.Context, cs kubernetes.Interface) (string, int, error) {
	selector := "app=ate-api-server"
	targetPort := intstr.FromInt(ateAPIPort)
	if svc, err := cs.CoreV1().Services(ateSystemNamespace).Get(ctx, ateAPIService, metav1.GetOptions{}); err == nil && svc != nil {
		if len(svc.Spec.Selector) > 0 {
			selector = labels.Set(svc.Spec.Selector).AsSelector().String()
		}
		for _, p := range svc.Spec.Ports {
			if p.Port == ateAPIPort {
				if p.TargetPort.Type == intstr.Int && p.TargetPort.IntVal > 0 {
					targetPort = p.TargetPort
				} else if p.TargetPort.Type == intstr.String && p.TargetPort.StrVal != "" {
					targetPort = p.TargetPort
				}
				break
			}
		}
	}

	pods, err := cs.CoreV1().Pods(ateSystemNamespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return "", 0, fmt.Errorf("listing %s/%s pods: %w", ateSystemNamespace, ateAPIService, err)
	}
	var fallback, chosen *corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
			continue
		}
		if fallback == nil {
			fallback = pod
		}
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				chosen = pod
				break
			}
		}
		if chosen != nil {
			break
		}
	}
	if chosen == nil {
		chosen = fallback
	}
	if chosen == nil {
		return "", 0, fmt.Errorf("no running pod for %s/svc/%s (selector %q)", ateSystemNamespace, ateAPIService, selector)
	}

	port := ateAPIPort
	switch targetPort.Type {
	case intstr.Int:
		if targetPort.IntVal > 0 {
			port = int(targetPort.IntVal)
		}
	case intstr.String:
		for _, c := range chosen.Spec.Containers {
			for _, cp := range c.Ports {
				if cp.Name == targetPort.StrVal && cp.ContainerPort > 0 {
					port = int(cp.ContainerPort)
					break
				}
			}
		}
	}
	return chosen.Name, port, nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
