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

// Command ax-sandbox-controller reconciles agents.x-k8s.io/v1alpha1 Sandbox CRs
// into Agent Substrate Tasks managed by an AX control plane.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Jefftree/ax-overseer/pkg/controller"
	"github.com/Jefftree/ax-overseer/pkg/substrate"
	axclient "github.com/google/ax/client"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	var (
		kubeconfig              string
		kubeContext             string
		namespace               string
		atespace                string
		axServer                string
		defaultImage            string
		defaultAteTemplate      string
		defaultWorkspace        string
		defaultGateway          string
		provisionRunnerTemplate bool
		resync                  time.Duration
	)

	flag.StringVar(&kubeconfig, "kubeconfig", "", "Path to kubeconfig file (empty uses in-cluster config, $KUBECONFIG, or ~/.kube/config)")
	flag.StringVar(&kubeContext, "context", "ax-local", "Kubeconfig context name when running out-of-cluster")
	flag.StringVar(&namespace, "namespace", "ax-overseer-proto", "Kubernetes namespace to watch for Sandbox CRs (empty watches all namespaces)")
	flag.StringVar(&atespace, "atespace", "default", "Default AX atespace for reconciled Tasks")
	flag.StringVar(&axServer, "ax-server", "", "Optional AX gRPC server URL (falls back to axclient.Dial via --context)")
	flag.StringVar(&defaultImage, "default-image", "", "Default digest-pinned (@sha256:...) AX runner image")
	flag.StringVar(&defaultAteTemplate, "default-ate-template", "", "Optional default Substrate ActorTemplate name (skips image template provisioning when set)")
	flag.StringVar(&defaultWorkspace, "default-workspace", "", "Optional default pre-warmed AX Workspace name")
	flag.StringVar(&defaultGateway, "default-gateway", "", "Optional default AX Gateway name")
	flag.BoolVar(&provisionRunnerTemplate, "provision-runner-template", true, "Provision a Substrate ActorTemplate running /usr/local/bin/ax-factory-runner for --default-image / ax.google.com/image")
	flag.DurationVar(&resync, "resync", 15*time.Second, "Informer resync period")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	restCfg, inCluster, err := loadKubeConfig(kubeconfig, kubeContext)
	if err != nil {
		fatal("loading Kubernetes config", err)
	}
	dynClient, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		fatal("creating Kubernetes dynamic client", err)
	}

	dialOpts := axclient.Options{
		ServerURL: axServer,
		FromEnv:   true,
	}
	if dialOpts.ServerURL == "" {
		if envServer := os.Getenv("AX_SERVER"); envServer != "" {
			dialOpts.ServerURL = envServer
		} else if !inCluster {
			dialOpts.Context = kubeContext
		}
	}

	ax, conn, err := axclient.Dial(ctx, dialOpts)
	if err != nil {
		fatal("dialing AX control plane", err)
	}
	defer func() {
		if cerr := conn.Close(); cerr != nil {
			slog.Warn("closing AX client connection", "error", cerr)
		}
	}()

	var tplProvisioner controller.TemplateProvisioner
	if provisionRunnerTemplate {
		p, err := substrate.DialProvisioner(ctx, restCfg, inCluster)
		if err != nil {
			fatal("dialing Substrate Control API for runner template provisioning", err)
		}
		defer p.Close()
		tplProvisioner = p
		logger.Info("Substrate runner template provisioner enabled")
	}

	reconciler := controller.NewReconciler(dynClient, ax, controller.Config{
		Namespace:           namespace,
		DefaultAtespace:     atespace,
		DefaultImage:        defaultImage,
		DefaultAteTemplate:  defaultAteTemplate,
		DefaultWorkspace:    defaultWorkspace,
		DefaultGateway:      defaultGateway,
		TemplateProvisioner: tplProvisioner,
		ResyncPeriod:        resync,
		Logger:              logger,
	})

	if err := reconciler.Run(ctx); err != nil {
		fatal("controller exited with error", err)
	}
}

func loadKubeConfig(kubeconfigPath, kubeContext string) (*rest.Config, bool, error) {
	if kubeconfigPath == "" {
		if cfg, err := rest.InClusterConfig(); err == nil {
			return cfg, true, nil
		}
	}

	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfigPath != "" {
		rules.ExplicitPath = kubeconfigPath
	}
	overrides := &clientcmd.ConfigOverrides{}
	if kubeContext != "" {
		overrides.CurrentContext = kubeContext
	}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
	if err != nil {
		return nil, false, fmt.Errorf("building kubeconfig (path=%q context=%q): %w", kubeconfigPath, kubeContext, err)
	}
	return cfg, false, nil
}

func fatal(msg string, err error) {
	slog.Error(msg, "error", err)
	os.Exit(1)
}
