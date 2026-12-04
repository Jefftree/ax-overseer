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

package substrate

import (
	"context"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeControlClient struct {
	ateapipb.ControlClient

	mu        sync.Mutex
	atespaces map[string]bool
	templates map[string]*ateapipb.ActorTemplate
	creates   int
}

func newFakeControlClient() *fakeControlClient {
	return &fakeControlClient{
		atespaces: map[string]bool{},
		templates: map[string]*ateapipb.ActorTemplate{},
	}
}

func (f *fakeControlClient) CreateAtespace(_ context.Context, req *ateapipb.CreateAtespaceRequest, _ ...grpc.CallOption) (*ateapipb.Atespace, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name := req.GetAtespace().GetMetadata().GetName()
	if f.atespaces[name] {
		return nil, status.Errorf(codes.AlreadyExists, "atespace %s already exists", name)
	}
	f.atespaces[name] = true
	return req.GetAtespace(), nil
}

func (f *fakeControlClient) GetActorTemplate(_ context.Context, req *ateapipb.GetActorTemplateRequest, _ ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ref := req.GetActorTemplate()
	k := ref.GetAtespace() + "/" + ref.GetName()
	t, ok := f.templates[k]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "template %s not found", k)
	}
	return t, nil
}

func (f *fakeControlClient) CreateActorTemplate(_ context.Context, req *ateapipb.CreateActorTemplateRequest, _ ...grpc.CallOption) (*ateapipb.ActorTemplate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates++
	t := req.GetActorTemplate()
	k := t.GetMetadata().GetAtespace() + "/" + t.GetMetadata().GetName()
	f.templates[k] = t
	return t, nil
}

func TestEnsureRunnerTemplate_CreatesCustomEntrypointTemplateAndCaches(t *testing.T) {
	fake := newFakeControlClient()
	p := NewProvisionerWithClient(fake)
	const img = "localhost:5001/ax-factory-runner@sha256:1111111111111111111111111111111111111111111111111111111111111111"

	name, err := p.EnsureRunnerTemplate(context.Background(), "default", img, "2000m", "4Gi")
	if err != nil {
		t.Fatalf("EnsureRunnerTemplate() error = %v", err)
	}
	if !strings.HasPrefix(name, "ov-factory-") {
		t.Fatalf("template name = %q, want ov-factory- prefix", name)
	}

	tmpl := fake.templates["default/"+name]
	if tmpl == nil {
		t.Fatalf("expected created template %q", name)
	}
	c := tmpl.GetContainers()[0]
	if !slices.Equal(c.GetCommand(), []string{DefaultRunnerCommand}) {
		t.Errorf("container command = %v, want [%s]", c.GetCommand(), DefaultRunnerCommand)
	}
	var foundTrustVol, foundTrustMount bool
	var trustMountPath, trustBundleFile string
	for _, v := range tmpl.GetVolumes() {
		if v.GetName() == "ax-runner" {
			t.Errorf("unexpected stock ax-runner volume mounted on custom runner template")
		}
		if v.GetName() == "egress-trust-bundle" {
			foundTrustVol = true
			if ds := v.GetSystemInfo().GetDataSources(); len(ds) > 0 && ds[0].GetTrustBundle() != nil {
				trustBundleFile = ds[0].GetTrustBundle().GetPath()
			}
		}
	}
	for _, m := range c.GetVolumeMounts() {
		if m.GetName() == "egress-trust-bundle" {
			foundTrustMount = true
			trustMountPath = m.GetMountPath()
		}
	}
	if !foundTrustVol || !foundTrustMount || path.Join(trustMountPath, trustBundleFile) != v1alpha1.EgressTrustBundlePath {
		t.Errorf("egress-trust-bundle vol=%v mount=%v resolved=%q, want %q",
			foundTrustVol, foundTrustMount, path.Join(trustMountPath, trustBundleFile), v1alpha1.EgressTrustBundlePath)
	}
	if got := tmpl.GetResources().GetLimits().GetCpuMillicores(); got != 2000 {
		t.Errorf("cpu limit = %d, want 2000", got)
	}
	if got := tmpl.GetResources().GetLimits().GetMemoryBytes(); got != 4<<30 {
		t.Errorf("memory limit = %d, want %d", got, int64(4<<30))
	}
	if got := tmpl.GetSnapshotConfig().GetPreferredFidelity(); got != ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS {
		t.Errorf("snapshot fidelity = %v, want ROOTFS", got)
	}

	// Second call is served from cache without another CreateActorTemplate RPC.
	name2, err := p.EnsureRunnerTemplate(context.Background(), "default", img, "2000m", "4Gi")
	if err != nil {
		t.Fatalf("second EnsureRunnerTemplate() error = %v", err)
	}
	if name2 != name || fake.creates != 1 {
		t.Fatalf("name2=%q creates=%d, want name=%q creates=1", name2, fake.creates, name)
	}
}
