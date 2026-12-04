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

package main

import (
	"slices"
	"testing"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

func TestPrepareTask_DefaultsCommandAndEnv(t *testing.T) {
	in := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "sb-test"},
		Spec: &v1alpha1.TaskSpec{
			Env: []*v1alpha1.EnvVar{
				{Name: "HOME", Value: "/workspaces/custom-home"},
				{Name: "FOO", Value: "bar"},
			},
		},
	}

	got, err := prepareTask(in, nil)
	if err != nil {
		t.Fatalf("prepareTask error = %v", err)
	}
	if !slices.Equal(got.GetSpec().GetCommands(), []string{"factory", "daemon"}) {
		t.Fatalf("commands = %v, want [factory daemon]", got.GetSpec().GetCommands())
	}

	env := make(map[string]string)
	for _, e := range got.GetSpec().GetEnv() {
		env[e.GetName()] = e.GetValue()
	}
	wantEnv := map[string]string{
		"HOME":       "/workspaces/custom-home",
		"FOO":        "bar",
		"GOCACHE":    "/workspaces/.cache/go-build",
		"GOMODCACHE": "/workspaces/.cache/mod",
		"TMPDIR":     "/workspaces/.tmp",
	}
	for k, want := range wantEnv {
		if env[k] != want {
			t.Errorf("env[%q] = %q, want %q", k, env[k], want)
		}
	}
}

func TestPrepareTask_PreservesExplicitCommand(t *testing.T) {
	in := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "sb-custom"},
		Spec: &v1alpha1.TaskSpec{
			Commands: []string{"bash", "-c", "sleep infinity"},
		},
	}

	got, err := prepareTask(in, nil)
	if err != nil {
		t.Fatalf("prepareTask error = %v", err)
	}
	if !slices.Equal(got.GetSpec().GetCommands(), []string{"bash", "-c", "sleep infinity"}) {
		t.Fatalf("commands = %v, want explicit command preserved", got.GetSpec().GetCommands())
	}
}
