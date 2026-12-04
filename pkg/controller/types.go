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
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	// Annotations written by ax-sandbox-controller onto reconciled Sandbox CRs.
	// AnnotationAtespace is also read as an optional per-Sandbox override.
	AnnotationAtespace = "ax.google.com/atespace"
	AnnotationTask     = "ax.google.com/task"
	AnnotationActor    = "ax.google.com/actor"
	AnnotationTarget   = "ax.google.com/target"
	AnnotationState    = "ax.google.com/state"
	AnnotationWarnings = "ax.google.com/warnings"

	// Optional override annotations read from Sandbox CRs.
	AnnotationWorkspace   = "ax.google.com/workspace"
	AnnotationGateway     = "ax.google.com/gateway"
	AnnotationImage       = "ax.google.com/image"
	AnnotationAteTemplate = "ax.google.com/ate-template"

	// Finalizer ensuring the backing AX Task is deleted before the Sandbox CR disappears.
	FinalizerTaskCleanup = "ax.google.com/task-cleanup"

	// Labels stamped onto created AX Tasks to identify their owning Sandbox CR.
	LabelSandboxNamespace = "ax-overseer.io/sandbox-ns"
	LabelSandboxName      = "ax-overseer.io/sandbox-name"

	// StateWaitingCapacity is written to ax.google.com/state when ResumeTask fails
	// with Unavailable or ResourceExhausted due to Substrate capacity saturation.
	StateWaitingCapacity = "WAITING_CAPACITY"

	// ConditionTypeReady is the Kubernetes condition type reported in Sandbox status.
	ConditionTypeReady = "Ready"

	maxTaskNameLength = 63
	hashSuffixLength  = 8
)

// SandboxGVR is the GroupVersionResource for agents.x-k8s.io/v1alpha1 Sandbox CRs.
var SandboxGVR = schema.GroupVersionResource{
	Group:    "agents.x-k8s.io",
	Version:  "v1alpha1",
	Resource: "sandboxes",
}

// TaskName returns a deterministic RFC-1123 lowercase AX Task name (<=63 chars)
// for a Sandbox identified by namespace and name.
func TaskName(namespace, name string) string {
	sanNS := sanitizeLabel(namespace)
	sanName := sanitizeLabel(name)

	var parts []string
	parts = append(parts, "sb")
	if sanNS != "" {
		parts = append(parts, sanNS)
	}
	if sanName != "" {
		parts = append(parts, sanName)
	}
	base := strings.Join(parts, "-")

	lossless := sanNS == namespace && sanName == name && sanNS != "" && sanName != ""
	if lossless && len(base) <= maxTaskNameLength {
		return base
	}

	sum := sha256.Sum256([]byte(namespace + "/" + name))
	suffix := hex.EncodeToString(sum[:hashSuffixLength/2])

	maxPrefix := maxTaskNameLength - 1 - len(suffix)
	prefix := base
	if len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	prefix = strings.TrimRight(prefix, "-")
	if prefix == "" {
		prefix = "sb"
	}
	return prefix + "-" + suffix
}

// FormatTaskState returns the AX TaskState enum name stripped of the TASK_STATE_ prefix.
func FormatTaskState(state v1alpha1.TaskState) string {
	s := state.String()
	if trimmed, ok := strings.CutPrefix(s, "TASK_STATE_"); ok {
		return trimmed
	}
	return s
}

func sanitizeLabel(s string) string {
	s = strings.ToLower(s)
	var b strings.Builder
	b.Grow(len(s))
	prevDash := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteByte(c)
			prevDash = false
			continue
		}
		if !prevDash && b.Len() > 0 {
			b.WriteByte('-')
			prevDash = true
		}
	}
	return strings.TrimRight(b.String(), "-")
}
