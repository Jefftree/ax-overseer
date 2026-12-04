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

// Command ax-factory-runner is the PID 1 entrypoint for running the Overseer
// `factory daemon` inside an AX / Agent Substrate sandbox. It embeds
// github.com/google/ax/runner (AwaitPush: true) and reverse-proxies /v1/* on
// port 80 to the loopback factory daemon on 127.0.0.1:49990.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Jefftree/ax-overseer/pkg/runnerproxy"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/ax/runner"
	"google.golang.org/protobuf/proto"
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

func main() {
	var (
		cfg      runner.Config
		upstream string
		taskFile string
		wsFile   string
	)
	flag.IntVar(&cfg.Port, "port", runner.DefaultPort, "Port for the AX probe, guest gRPC, and /v1/* proxy server")
	flag.IntVar(&cfg.MetadataPort, "metadata-port", runner.DefaultMetadataPort, "Loopback-only port for AX metadata endpoints")
	flag.StringVar(&upstream, "upstream", runnerproxy.DefaultTargetURL, "Loopback factory daemon base URL to proxy /v1/* requests to")
	flag.StringVar(&taskFile, "task-file", "", "Optional Task YAML file for local runs (disables AwaitPush)")
	flag.StringVar(&wsFile, "workspace-file", "", "Optional Workspace YAML file for local runs")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	proxy, err := runnerproxy.New(upstream)
	if err != nil {
		fatal(err)
	}

	var task v1alpha1.Task
	if err := runner.LoadSpec(taskFile, "AX_TASK_YAML", &task); err != nil {
		fatal(err)
	} else if task.GetMetadata() != nil {
		cfg.Task = &task
	}
	if cfg.Task == nil && taskFile == "" && os.Getenv("AX_TASK_YAML") == "" {
		cfg.AwaitPush = true
	}

	var ws v1alpha1.Workspace
	if err := runner.LoadSpec(wsFile, "AX_WORKSPACE_YAML", &ws); err != nil {
		fatal(err)
	} else if ws.GetMetadata() != nil {
		cfg.Workspace = &ws
	}

	cfg.Handler = proxy
	cfg.PrepareTask = prepareTask

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := runner.Run(ctx, cfg); err != nil {
		fatal(err)
	}
}

// prepareTask defaults empty spec.commands to ["factory", "daemon"] and ensures
// standard Go, home, and tmp directories point inside /workspaces so state
// persists across AX snapshots.
func prepareTask(task *v1alpha1.Task, _ *v1alpha1.Workspace) (*v1alpha1.Task, error) {
	if task == nil {
		return nil, nil
	}
	out := proto.Clone(task).(*v1alpha1.Task)
	if out.Spec == nil {
		out.Spec = &v1alpha1.TaskSpec{}
	}
	if len(out.Spec.Commands) == 0 {
		out.Spec.Commands = []string{"factory", "daemon"}
	}

	existing := make(map[string]bool, len(out.Spec.Env))
	for _, e := range out.Spec.Env {
		if e != nil && e.Name != "" {
			existing[e.Name] = true
		}
	}
	for _, def := range defaultFactoryEnv {
		if !existing[def.name] {
			out.Spec.Env = append(out.Spec.Env, &v1alpha1.EnvVar{
				Name:  def.name,
				Value: def.value,
			})
		}
	}
	return out, nil
}

func fatal(err error) {
	slog.Error("ax-factory-runner failed", "error", err)
	os.Exit(1)
}
