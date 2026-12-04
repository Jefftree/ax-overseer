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

package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Jefftree/ax-overseer/pkg/controller"
	"github.com/Jefftree/ax-overseer/pkg/substrate"
	factoryaxrouter "github.com/gke-labs/gemini-for-kubernetes-development/factory/pkg/axrouter"
	factoryclients "github.com/gke-labs/gemini-for-kubernetes-development/factory/pkg/clients"
	watchsandbox "github.com/gke-labs/gemini-for-kubernetes-development/factory/pkg/commands/watch/sandbox"
	"github.com/gke-labs/gemini-for-kubernetes-development/factory/pkg/spool"
	"github.com/gke-labs/gemini-for-kubernetes-development/factory/pkg/taskapi"
	repoacpd "github.com/gke-labs/gemini-for-kubernetes-development/repo-agent/pkg/acpd"
	"github.com/gke-labs/gemini-for-kubernetes-development/repo-agent/pkg/factorycli"
	"github.com/gke-labs/gemini-for-kubernetes-development/repo-agent/pkg/podacpd"
	axclient "github.com/google/ax/client"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	defaultNamespace   = "ax-overseer-proto"
	defaultKubeContext = "ax-local"
	defaultAtespace    = "default"
	demoSandboxName    = "demo-sb"
	warmSandboxName    = "warm-sb"
	warmWorkspaceName  = "ov-proto-warm-ws"
)

type envConfig struct {
	namespace   string
	kubeContext string
	atespace    string
	image       string
	factoryBin  string
	axBin       string
}

func loadEnvConfig(t *testing.T) envConfig {
	t.Helper()
	if os.Getenv("AX_OVERSEER_E2E") != "true" {
		t.Skip("skipping live E2E test; set AX_OVERSEER_E2E=true to run")
	}
	ns := envOr("AX_OVERSEER_E2E_NAMESPACE", defaultNamespace)
	kubeCtx := envOr("AX_OVERSEER_E2E_CONTEXT", defaultKubeContext)
	atespace := envOr("AX_OVERSEER_E2E_ATESPACE", defaultAtespace)
	image := strings.TrimSpace(os.Getenv("AX_OVERSEER_E2E_IMAGE"))
	if image == "" {
		t.Fatal("AX_OVERSEER_E2E_IMAGE (digest-pinned @sha256:...) is required")
	}
	factoryBin := envOr("AX_OVERSEER_E2E_FACTORY_BIN", filepath.Join("..", "..", "bin", "factory"))
	if abs, err := filepath.Abs(factoryBin); err == nil {
		factoryBin = abs
	}
	if _, err := os.Stat(factoryBin); err != nil {
		t.Fatalf("factory CLI binary not found at %s: %v", factoryBin, err)
	}
	home, _ := os.UserHomeDir()
	axBin := envOr("AX_OVERSEER_E2E_AX_BIN", filepath.Join(home, ".ax", "bin", "ax"))
	return envConfig{
		namespace:   ns,
		kubeContext: kubeCtx,
		atespace:    atespace,
		image:       image,
		factoryBin:  factoryBin,
		axBin:       axBin,
	}
}

func envOr(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func loadRestConfig(t *testing.T, kubeContext string) *rest.Config {
	t.Helper()
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	overrides := &clientcmd.ConfigOverrides{CurrentContext: kubeContext}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
	if err != nil {
		t.Fatalf("loading kubeconfig for context %q: %v", kubeContext, err)
	}
	return cfg
}

func TestOverseerOnAXLiveE2E(t *testing.T) {
	cfg := loadEnvConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	restCfg := loadRestConfig(t, cfg.kubeContext)
	dyn, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		t.Fatalf("creating dynamic client: %v", err)
	}
	cs, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		t.Fatalf("creating kubernetes clientset: %v", err)
	}
	ax, axConn, err := axclient.Dial(ctx, axclient.Options{Context: cfg.kubeContext, FromEnv: true})
	if err != nil {
		t.Fatalf("dialing AX control plane: %v", err)
	}
	t.Cleanup(func() { _ = axConn.Close() })

	prov, err := substrate.DialProvisioner(ctx, restCfg, false)
	if err != nil {
		t.Fatalf("dialing Substrate template provisioner: %v", err)
	}
	t.Cleanup(prov.Close)

	// Ensure clean starting slate for our proto test objects only.
	cleanupResources(ctx, t, dyn, ax, cfg)
	// Safety cleanup on test failure/abort (registered after axConn/prov Close so
	// t.Cleanup LIFO runs resource cleanup while clients are still open).
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cleanCancel()
		cleanupResources(cleanCtx, t, dyn, ax, cfg)
	})

	sbClient := dyn.Resource(controller.SandboxGVR).Namespace(cfg.namespace)
	var demoTarget string
	var task1ID, task2ID string

	// =========================================================================
	// Scenario 1: Create -> Running + Zero Pods/PVCs + real factory CLI
	// =========================================================================
	t.Run("Scenario1_CreateRunning_ZeroPodsPVCs_FactoryCLI", func(t *testing.T) {
		createStart := time.Now()
		sbObj := newSandboxObject(cfg.namespace, demoSandboxName, 1, nil)
		if _, err := sbClient.Create(ctx, sbObj, metav1.CreateOptions{}); err != nil {
			t.Fatalf("creating Sandbox %s: %v", demoSandboxName, err)
		}

		sb := waitForSandboxState(ctx, t, sbClient, demoSandboxName, "RUNNING", "True", 3*time.Minute)
		crReadyDur := time.Since(createStart)
		ann := sb.GetAnnotations()
		demoTarget = ann[controller.AnnotationTarget]
		if demoTarget == "" {
			t.Fatalf("expected non-empty %s annotation, got annotations=%v", controller.AnnotationTarget, ann)
		}
		t.Logf("METRIC scenario1_cr_ready=%s target=%s task=%s", crReadyDur.Round(time.Millisecond), demoTarget, ann[controller.AnnotationTask])

		// Assert 0 Pods and 0 PVCs in ax-overseer-proto.
		pods, err := cs.CoreV1().Pods(cfg.namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("listing pods in %s: %v", cfg.namespace, err)
		}
		if len(pods.Items) != 0 {
			t.Fatalf("expected 0 Pods in %s, got %d", cfg.namespace, len(pods.Items))
		}
		pvcs, err := cs.CoreV1().PersistentVolumeClaims(cfg.namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("listing PVCs in %s: %v", cfg.namespace, err)
		}
		if len(pvcs.Items) != 0 {
			t.Fatalf("expected 0 PVCs in %s, got %d", cfg.namespace, len(pvcs.Items))
		}
		t.Logf("Verified 0 Pods and 0 PVCs in namespace %s", cfg.namespace)

		// Real patched factory CLI: sandbox list & inspect.
		listOut := runCmd(t, cfg.factoryBin, "sandbox", "list", "-n", cfg.namespace)
		t.Logf("factory sandbox list:\n%s", listOut)
		if !strings.Contains(listOut, demoSandboxName) || !strings.Contains(listOut, "AX:RUNNING") {
			t.Fatalf("factory sandbox list missing %s or AX:RUNNING:\n%s", demoSandboxName, listOut)
		}
		inspectOut := runCmd(t, cfg.factoryBin, "sandbox", "inspect", "-n", cfg.namespace, demoSandboxName)
		t.Logf("factory sandbox inspect:\n%s", inspectOut)
		for _, want := range []string{"Backend: AX", "AX Target: " + demoTarget, "AX State: RUNNING"} {
			if !strings.Contains(inspectOut, want) {
				t.Fatalf("factory sandbox inspect missing %q:\n%s", want, inspectOut)
			}
		}

		// Connect via taskapi over atenet-router and verify /v1/version + /v1/disk.
		tsb, err := taskapi.ConnectServer(ctx, cfg.namespace, demoSandboxName)
		if err != nil {
			t.Fatalf("taskapi.ConnectServer(%s/%s): %v", cfg.namespace, demoSandboxName, err)
		}
		defer tsb.Close()
		coldBootDur := time.Since(createStart)
		t.Logf("METRIC scenario1_cold_boot_to_taskapi=%s", coldBootDur.Round(time.Millisecond))

		// Verify /v1/version fields directly via axrouter local proxy.
		baseURL, closeProxy, err := factoryaxrouter.ForConfig(restCfg).OpenLocalProxy(ctx, demoTarget)
		if err != nil {
			t.Fatalf("OpenLocalProxy(%s): %v", demoTarget, err)
		}
		defer closeProxy()

		ver := getVersion(ctx, t, baseURL)
		t.Logf("GET /v1/version => %+v", ver)
		if ver.API < 1 || ver.Sessions < 1 || ver.Secrets < 1 || ver.Uploads < 1 || ver.Disk < 1 || ver.Terminals < 1 {
			t.Fatalf("unexpected /v1/version capabilities: %+v", ver)
		}

		disk, err := tsb.Disk(ctx)
		if err != nil {
			t.Fatalf("GET /v1/disk via taskapi: %v", err)
		}
		t.Logf("GET /v1/disk => %s (%+v)", disk.String(), disk)
		if disk.Size == 0 {
			t.Fatalf("expected non-zero disk Size, got %+v", disk)
		}
	})
	if t.Failed() {
		t.Fatal("Scenario 1 failed; aborting remaining scenarios")
	}

	// =========================================================================
	// Scenario 2: Multi-task execution + live chunked streaming + files + state
	// =========================================================================
	t.Run("Scenario2_MultiTask_StreamingLogs_Files_StatePersistence", func(t *testing.T) {
		tsb, err := taskapi.ConnectServer(ctx, cfg.namespace, demoSandboxName)
		if err != nil {
			t.Fatalf("taskapi.ConnectServer: %v", err)
		}
		defer tsb.Close()

		baseURL, closeProxy, err := factoryaxrouter.ForConfig(restCfg).OpenLocalProxy(ctx, demoTarget)
		if err != nil {
			t.Fatalf("OpenLocalProxy: %v", err)
		}
		defer closeProxy()
		directClient := taskapi.NewClient(baseURL, &http.Client{})

		task1ID = fmt.Sprintf("task1-%d", time.Now().Unix())
		recipe1 := []byte(`name: e2e-task1
start:
  steps:
    - id: emit
      run: |
        set -eu
        echo "STREAM_LINE_1 $(date +%s%3N)"
        sleep 0.7
        echo "STREAM_LINE_2 $(date +%s%3N)"
        sleep 0.7
        echo "STREAM_LINE_3 $(date +%s%3N)"
        printf 'persisted-from-task-1\n' > /workspaces/persisted.txt
        printf 'summary: e2e-ok\nresult: passed\n' > "$TASK_DIR/task-output.yaml"
`)
		err = tsb.Start(ctx, spool.Task{
			ID:          task1ID,
			RunName:     task1ID,
			Recipe:      "e2e-task1",
			SubmittedAt: time.Now().UTC(),
		}, recipe1, recipe1, map[string]string{}, map[string]string{"REPO_NAME": "."}, nil, nil)
		if err != nil {
			t.Fatalf("starting Task #1: %v", err)
		}

		// Stream GET /v1/tasks/{id}/log?offset=0&follow=true and confirm chunks arrive BEFORE EOF.
		logStream, err := directClient.Log(ctx, task1ID, 0, true)
		if err != nil {
			t.Fatalf("opening live log stream for %s: %v", task1ID, err)
		}
		defer logStream.Close()

		var (
			line1At, line2At, line3At, eofAt time.Time
			stateAtLine1                     spool.State
			logBuf                           strings.Builder
		)
		scanner := bufio.NewScanner(logStream)
		for scanner.Scan() {
			line := scanner.Text()
			logBuf.WriteString(line + "\n")
			now := time.Now()
			if strings.Contains(line, "STREAM_LINE_1") && line1At.IsZero() {
				line1At = now
				if entry, gerr := directClient.Get(ctx, task1ID); gerr == nil {
					stateAtLine1 = entry.State
				}
			}
			if strings.Contains(line, "STREAM_LINE_2") && line2At.IsZero() {
				line2At = now
			}
			if strings.Contains(line, "STREAM_LINE_3") && line3At.IsZero() {
				line3At = now
			}
		}
		if err := scanner.Err(); err != nil {
			t.Fatalf("reading live log stream: %v", err)
		}
		eofAt = time.Now()

		if line1At.IsZero() || line2At.IsZero() || line3At.IsZero() {
			t.Fatalf("missing expected streamed lines in Task #1 log:\n%s", logBuf.String())
		}
		streamSpan := eofAt.Sub(line1At)
		t.Logf("METRIC scenario2_stream_line1_to_eof=%s line1_to_line3=%s state_at_line1=%s",
			streamSpan.Round(time.Millisecond), line3At.Sub(line1At).Round(time.Millisecond), stateAtLine1)
		if streamSpan < 500*time.Millisecond {
			t.Fatalf("expected live streaming chunks BEFORE task completion (line1->eof=%s < 500ms); output may have been buffered", streamSpan)
		}

		entry1 := waitForTaskExited(ctx, t, directClient, task1ID, 30*time.Second)
		if entry1.ExitCode != "0" {
			t.Fatalf("Task #1 exited with code %q, want 0; log:\n%s", entry1.ExitCode, logBuf.String())
		}

		// Verify GET /v1/tasks/{id}/files and ReadFile("task-output.yaml").
		files, err := tsb.Files(ctx, task1ID)
		if err != nil {
			t.Fatalf("tsb.Files(%s): %v", task1ID, err)
		}
		t.Logf("Task #1 files: %v", files)
		if !slices.Contains(files, "task-output.yaml") {
			t.Fatalf("task-output.yaml missing from files %v", files)
		}
		outBytes, err := tsb.ReadFile(ctx, task1ID, "task-output.yaml")
		if err != nil {
			t.Fatalf("ReadFile(task-output.yaml): %v", err)
		}
		const wantOutput = "summary: e2e-ok\nresult: passed\n"
		if string(outBytes) != wantOutput {
			t.Fatalf("task-output.yaml = %q, want %q", string(outBytes), wantOutput)
		}

		// Submit Task #2 into the SAME sandbox reading /workspaces/persisted.txt.
		task2ID = fmt.Sprintf("task2-%d", time.Now().Unix())
		recipe2 := []byte(`name: e2e-task2
start:
  steps:
    - id: verify_persist
      run: |
        set -eu
        val="$(cat /workspaces/persisted.txt)"
        echo "PERSISTED_OK: $val"
        test "$val" = "persisted-from-task-1"
`)
		err = tsb.Start(ctx, spool.Task{
			ID:          task2ID,
			RunName:     task2ID,
			Recipe:      "e2e-task2",
			SubmittedAt: time.Now().UTC(),
		}, recipe2, recipe2, map[string]string{}, map[string]string{"REPO_NAME": "."}, nil, nil)
		if err != nil {
			t.Fatalf("starting Task #2: %v", err)
		}
		entry2 := waitForTaskExited(ctx, t, directClient, task2ID, 30*time.Second)
		if entry2.ExitCode != "0" {
			var b bytes.Buffer
			_ = tsb.Log(ctx, task2ID, &b)
			t.Fatalf("Task #2 exited with code %q, want 0; log:\n%s", entry2.ExitCode, b.String())
		}

		// Verify real `factory sandbox logs` CLI fetches Task #2's log!
		cliLogs := runCmd(t, cfg.factoryBin, "sandbox", "logs", "-n", cfg.namespace, demoSandboxName)
		t.Logf("factory sandbox logs output:\n%s", cliLogs)
		if !strings.Contains(cliLogs, "PERSISTED_OK: persisted-from-task-1") {
			t.Fatalf("factory sandbox logs missing expected marker:\n%s", cliLogs)
		}
	})

	// =========================================================================
	// Scenario 3: Interactive WebSocket termd PTY + acpd + repo-agent + watch
	// =========================================================================
	t.Run("Scenario3_WebSocketPTY_ACPD_RepoAgent_WatchService", func(t *testing.T) {
		baseURL, closeProxy, err := factoryaxrouter.ForConfig(restCfg).OpenLocalProxy(ctx, demoTarget)
		if err != nil {
			t.Fatalf("OpenLocalProxy: %v", err)
		}
		defer closeProxy()

		// 3a. Create termd terminal & attach over real WebSocket via atenet-router -> ax-factory-runner -> factory daemon.
		createBody := `{"id":"e2e-pty","program":"shell","cols":80,"rows":24}`
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/terminals", strings.NewReader(createBody))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /v1/terminals: %v", err)
		}
		bodyBytes, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
			t.Fatalf("POST /v1/terminals status=%d body=%s", resp.StatusCode, string(bodyBytes))
		}
		defer func() {
			delReq, _ := http.NewRequestWithContext(context.Background(), http.MethodDelete, baseURL+"/v1/terminals/e2e-pty", nil)
			if r, derr := http.DefaultClient.Do(delReq); derr == nil {
				_ = r.Body.Close()
			}
		}()

		wsURL := "ws" + strings.TrimPrefix(baseURL, "http") + "/v1/terminals/e2e-pty/attach?offset=0"
		wsConn, wsResp, err := websocket.DefaultDialer.DialContext(ctx, wsURL, nil)
		if err != nil {
			statusStr := ""
			if wsResp != nil {
				b, _ := io.ReadAll(wsResp.Body)
				_ = wsResp.Body.Close()
				statusStr = fmt.Sprintf(" (HTTP %d: %s)", wsResp.StatusCode, string(b))
			}
			t.Fatalf("WebSocket dial %s failed%s: %v", wsURL, statusStr, err)
		}
		defer wsConn.Close()
		t.Logf("WebSocket upgrade to %s succeeded (HTTP %d)", wsURL, wsResp.StatusCode)

		// Read first frame (attached).
		_ = wsConn.SetReadDeadline(time.Now().Add(15 * time.Second))
		msgType, msgBytes, err := wsConn.ReadMessage()
		if err != nil {
			t.Fatalf("reading initial WS frame: %v", err)
		}
		if msgType != websocket.TextMessage || !strings.Contains(string(msgBytes), `"type":"attached"`) {
			t.Fatalf("unexpected initial WS frame (type=%d): %s", msgType, string(msgBytes))
		}

		// Send `echo AX_WS_OK` over WS input frame and wait for output.
		inputFrame := `{"type":"input","data":"echo AX_WS_OK\n"}`
		if err := wsConn.WriteMessage(websocket.TextMessage, []byte(inputFrame)); err != nil {
			t.Fatalf("writing WS input frame: %v", err)
		}

		var ptyOut strings.Builder
		deadline := time.Now().Add(15 * time.Second)
		foundMarker := false
		for time.Now().Before(deadline) {
			_ = wsConn.SetReadDeadline(deadline)
			mt, data, rerr := wsConn.ReadMessage()
			if rerr != nil {
				t.Fatalf("reading WS PTY output before AX_WS_OK: %v (output so far: %q)", rerr, ptyOut.String())
			}
			if mt == websocket.BinaryMessage {
				ptyOut.Write(data)
				if strings.Contains(ptyOut.String(), "AX_WS_OK") {
					foundMarker = true
					break
				}
			}
		}
		if !foundMarker {
			t.Fatalf("did not observe AX_WS_OK over WebSocket PTY; output=%q", ptyOut.String())
		}
		t.Logf("Verified bidirectional WebSocket PTY over atenet-router (received AX_WS_OK)")

		// 3b. Test repo-agent/pkg/podacpd.Dialer (SessionsForSandbox + TerminalsForSandbox).
		sb, err := sbClient.Get(ctx, demoSandboxName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("getting %s: %v", demoSandboxName, err)
		}
		dialer := podacpd.New(restCfg)
		defer dialer.Close()

		acpdClient, ok := dialer.SessionsForSandbox(ctx, sb, nil)
		if !ok || acpdClient == nil {
			t.Fatalf("podacpd.Dialer.SessionsForSandbox(sb, nil) returned ok=%v client=%v", ok, acpdClient)
		}
		// Verify live /v1/sessions round-trip (GET /v1/sessions returns {"sessions":[]}).
		sessResp, err := http.Get(baseURL + "/v1/sessions")
		if err != nil {
			t.Fatalf("GET /v1/sessions: %v", err)
		}
		sessBody, _ := io.ReadAll(sessResp.Body)
		_ = sessResp.Body.Close()
		if sessResp.StatusCode != http.StatusOK || !strings.Contains(string(sessBody), `"sessions"`) {
			t.Fatalf("GET /v1/sessions status=%d body=%s", sessResp.StatusCode, string(sessBody))
		}
		// Verify acpd.Client methods through podacpd.SessionsForSandbox against live daemon.
		if _, gerr := acpdClient.GetSession(ctx, "nonexistent-e2e-session"); !errors.Is(gerr, repoacpd.ErrNotFound) {
			t.Fatalf("acpdClient.GetSession(nonexistent) err = %v, want ErrNotFound", gerr)
		}
		acpdFiles, err := acpdClient.TaskFiles(ctx, task1ID)
		if err != nil {
			t.Fatalf("acpdClient.TaskFiles(%s) via podacpd: %v", task1ID, err)
		}
		if !slices.Contains(acpdFiles, "task-output.yaml") {
			t.Fatalf("acpdClient.TaskFiles(%s) missing task-output.yaml: %v", task1ID, acpdFiles)
		}
		acpdOut, err := acpdClient.ReadTaskFile(ctx, task1ID, "task-output.yaml")
		if err != nil || !strings.Contains(string(acpdOut), "summary: e2e-ok") {
			t.Fatalf("acpdClient.ReadTaskFile(%s, task-output.yaml) = %q, err=%v", task1ID, string(acpdOut), err)
		}
		t.Logf("podacpd.SessionsForSandbox succeeded (GET /v1/sessions=%s, GetSession=ErrNotFound, TaskFiles/ReadTaskFile OK)", strings.TrimSpace(string(sessBody)))

		termBaseURL, ok := dialer.TerminalsForSandbox(ctx, sb, nil)
		if !ok || termBaseURL == "" {
			t.Fatalf("podacpd.Dialer.TerminalsForSandbox(sb, nil) returned ok=%v base=%q", ok, termBaseURL)
		}
		termResp, err := http.Get(termBaseURL + "/v1/terminals")
		if err != nil {
			t.Fatalf("GET /v1/terminals via podacpd baseURL %s: %v", termBaseURL, err)
		}
		termBody, _ := io.ReadAll(termResp.Body)
		_ = termResp.Body.Close()
		if termResp.StatusCode != http.StatusOK || !strings.Contains(string(termBody), "e2e-pty") {
			t.Fatalf("GET /v1/terminals via podacpd status=%d body=%s", termResp.StatusCode, string(termBody))
		}
		t.Logf("podacpd.TerminalsForSandbox succeeded; active terminals=%s", strings.TrimSpace(string(termBody)))

		// 3c. Test repo-agent/pkg/factorycli.PodTaskProber.Probe directly against live demo-sb.
		patchSandboxAnnotations(ctx, t, sbClient, demoSandboxName, map[string]string{
			"sandbox.gemini.google.com/last-task-state": "Running",
			"sandbox.gemini.google.com/last-task-type":  "task1",
		})
		prober, err := factorycli.NewPodTaskProber()
		if err != nil {
			t.Fatalf("factorycli.NewPodTaskProber: %v", err)
		}
		probeRes, err := prober.Probe(ctx, cfg.namespace, demoSandboxName, "task1", "task1")
		if err != nil {
			t.Fatalf("PodTaskProber.Probe: %v", err)
		}
		if probeRes.State != factorycli.ProbeOrphanCompleted || probeRes.ExitCode != "0" {
			t.Fatalf("PodTaskProber.Probe = %+v, want ProbeOrphanCompleted exit 0", probeRes)
		}
		sbAfterProbe, err := sbClient.Get(ctx, demoSandboxName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("re-reading %s after probe: %v", demoSandboxName, err)
		}
		if got := sbAfterProbe.GetAnnotations()["sandbox.gemini.google.com/last-task-state"]; got != "Completed" {
			t.Fatalf("expected PodTaskProber to stamp last-task-state=Completed, got %q", got)
		}
		t.Logf("repo-agent PodTaskProber.Probe verified (ProbeOrphanCompleted, exit=0, stamped Completed)")

		// 3d. Test factory/pkg/commands/watch/sandbox.Service (IsTaskRunning + CountRunningTasks).
		patchSandboxAnnotations(ctx, t, sbClient, demoSandboxName, map[string]string{
			"sandbox.gemini.google.com/last-task-state": "Running",
			"sandbox.gemini.google.com/last-task-type":  "task2",
		})
		fcKube, err := factoryclients.NewKubernetesClient()
		if err != nil {
			t.Fatalf("factory clients.NewKubernetesClient: %v", err)
		}
		watchSvc := watchsandbox.NewService(
			watchsandbox.ServiceConfig{Namespace: cfg.namespace, Owner: "demo-owner", Repo: "demo-repo"},
			watchsandbox.ServiceDeps{Kube: fcKube},
		)
		cntBefore, err := watchSvc.CountRunningTasks(ctx)
		if err != nil {
			t.Fatalf("CountRunningTasks (before): %v", err)
		}
		if cntBefore != 1 {
			t.Fatalf("CountRunningTasks (before) = %d, want 1", cntBefore)
		}
		running, err := watchSvc.IsTaskRunning(ctx, demoSandboxName)
		if err != nil {
			t.Fatalf("IsTaskRunning: %v", err)
		}
		if running {
			t.Fatalf("IsTaskRunning = true, want false (Task #2 already exited 0)")
		}
		cntAfter, err := watchSvc.CountRunningTasks(ctx)
		if err != nil {
			t.Fatalf("CountRunningTasks (after): %v", err)
		}
		if cntAfter != 0 {
			t.Fatalf("CountRunningTasks (after) = %d, want 0", cntAfter)
		}
		t.Logf("factory watch/sandbox.Service verified (CountRunningTasks 1->0, IsTaskRunning=false)")
	})

	// =========================================================================
	// Scenario 4: Suspend & Resume + checkpoint survival + auto-resume probe
	// =========================================================================
	t.Run("Scenario4_SuspendResume_CheckpointSurvival_AutoResumeProbe", func(t *testing.T) {
		suspendStart := time.Now()
		patchSandboxReplicas(ctx, t, sbClient, demoSandboxName, 0)
		waitForSandboxState(ctx, t, sbClient, demoSandboxName, "SUSPENDED", "False", 2*time.Minute)
		suspendDur := time.Since(suspendStart)
		t.Logf("METRIC scenario4_suspend=%s", suspendDur.Round(time.Millisecond))

		// Empirically probe GET /v1/version directly via atenet-router while actor is SUSPENDED.
		baseURL, closeProxy, err := factoryaxrouter.ForConfig(restCfg).OpenLocalProxy(ctx, demoTarget)
		if err != nil {
			t.Fatalf("OpenLocalProxy during suspend probe: %v", err)
		}
		probeStart := time.Now()
		probeCtx, probeCancel := context.WithTimeout(ctx, 15*time.Second)
		req, _ := http.NewRequestWithContext(probeCtx, http.MethodGet, baseURL+"/v1/version", nil)
		resp, probeErr := (&http.Client{Timeout: 15 * time.Second}).Do(req)
		probeDur := time.Since(probeStart)
		probeCancel()
		closeProxy()

		if probeErr != nil {
			t.Logf("OBSERVATION suspended_router_probe: error after %s: %v", probeDur.Round(time.Millisecond), probeErr)
		} else {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			t.Logf("OBSERVATION suspended_router_probe: HTTP %d after %s body=%q", resp.StatusCode, probeDur.Round(time.Millisecond), strings.TrimSpace(string(body)))
		}

		// Inspect AX task state immediately after probe to see if router auto-resumed it.
		taskName := controller.TaskName(cfg.namespace, demoSandboxName)
		if axTask, gerr := ax.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: cfg.atespace, Name: taskName}); gerr == nil {
			stateAfterProbe := controller.FormatTaskState(axTask.GetStatus().GetState())
			t.Logf("OBSERVATION ax_task_state_after_suspended_probe=%s", stateAfterProbe)
			if axTask.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
				t.Logf("Router probe woke actor (%s); re-suspending cleanly before measuring controller resume", stateAfterProbe)
				if _, serr := ax.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{Atespace: cfg.atespace, Name: taskName}); serr != nil {
					t.Fatalf("re-suspending AX task after auto-resume probe: %v", serr)
				}
				waitForAXTaskState(ctx, t, ax, cfg.atespace, taskName, v1alpha1.TaskState_TASK_STATE_SUSPENDED, 2*time.Minute)
			}
		}

		// Controller-driven Resume via spec.replicas=1.
		resumeStart := time.Now()
		patchSandboxReplicas(ctx, t, sbClient, demoSandboxName, 1)
		waitForSandboxState(ctx, t, sbClient, demoSandboxName, "RUNNING", "True", 2*time.Minute)
		resumeCRDur := time.Since(resumeStart)

		// Connect via taskapi and verify daemon answers /v1/version.
		tsb, err := taskapi.ConnectServer(ctx, cfg.namespace, demoSandboxName)
		if err != nil {
			t.Fatalf("taskapi.ConnectServer after resume: %v", err)
		}
		defer tsb.Close()
		resumeFullDur := time.Since(resumeStart)
		t.Logf("METRIC scenario4_warm_resume_cr=%s scenario4_warm_resume_taskapi=%s",
			resumeCRDur.Round(time.Millisecond), resumeFullDur.Round(time.Millisecond))

		// Verify Task #1 & Task #2 history survived in GET /v1/tasks.
		entries, err := tsb.List(ctx)
		if err != nil {
			t.Fatalf("tsb.List after resume: %v", err)
		}
		found1, found2 := false, false
		for _, e := range entries {
			if e.ID == task1ID {
				found1 = true
			}
			if e.ID == task2ID {
				found2 = true
			}
		}
		if !found1 || !found2 {
			t.Fatalf("expected Task #1 (%s) and Task #2 (%s) to survive resume, got entries=%+v", task1ID, task2ID, entries)
		}
		t.Logf("Verified Task #1 and Task #2 history survived suspend/resume (%d total tasks)", len(entries))

		// Submit Task #3 verifying /workspaces/persisted.txt survived checkpoint!
		task3ID := fmt.Sprintf("task3-%d", time.Now().Unix())
		recipe3 := []byte(`name: e2e-task3
start:
  steps:
    - id: verify_after_resume
      run: |
        set -eu
        val="$(cat /workspaces/persisted.txt)"
        echo "POST_RESUME_OK: $val"
        test "$val" = "persisted-from-task-1"
`)
		err = tsb.Start(ctx, spool.Task{
			ID:          task3ID,
			RunName:     task3ID,
			Recipe:      "e2e-task3",
			SubmittedAt: time.Now().UTC(),
		}, recipe3, recipe3, map[string]string{}, map[string]string{"REPO_NAME": "."}, nil, nil)
		if err != nil {
			t.Fatalf("starting Task #3 after resume: %v", err)
		}
		baseURL2, closeProxy2, err := factoryaxrouter.ForConfig(restCfg).OpenLocalProxy(ctx, demoTarget)
		if err != nil {
			t.Fatalf("OpenLocalProxy after resume: %v", err)
		}
		defer closeProxy2()
		entry3 := waitForTaskExited(ctx, t, taskapi.NewClient(baseURL2, &http.Client{}), task3ID, 30*time.Second)
		if entry3.ExitCode != "0" {
			var b bytes.Buffer
			_ = tsb.Log(ctx, task3ID, &b)
			t.Fatalf("Task #3 failed after resume (exit=%q); log:\n%s", entry3.ExitCode, b.String())
		}
		t.Logf("Verified Task #3 succeeded after suspend/resume and read /workspaces/persisted.txt")
	})

	// =========================================================================
	// Scenario 5: Pre-warmed AX Workspace Snapshot binding
	// =========================================================================
	t.Run("Scenario5_PrewarmedAXWorkspaceSnapshot", func(t *testing.T) {
		// Provision custom-runner ActorTemplate for our ax-factory-runner image so
		// the Workspace's pre-warmed snapshot runs ax-factory-runner as PID 1.
		tplName, err := prov.EnsureRunnerTemplate(ctx, cfg.atespace, cfg.image, "", "")
		if err != nil {
			t.Fatalf("EnsureRunnerTemplate for warm workspace: %v", err)
		}
		t.Logf("Using ActorTemplate %s/%s for Workspace %s (image=%s)", cfg.atespace, tplName, warmWorkspaceName, cfg.image)

		wsStart := time.Now()
		_, err = ax.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{
			Workspace: &v1alpha1.Workspace{
				ApiVersion: v1alpha1.APIVersion,
				Kind:       v1alpha1.KindWorkspace,
				Metadata: &v1alpha1.ObjectMeta{
					Name:     warmWorkspaceName,
					Atespace: cfg.atespace,
				},
				Spec: &v1alpha1.WorkspaceSpec{
					Profile: &v1alpha1.Profile{
						AteTemplate: &v1alpha1.ObjectRef{
							Name:     tplName,
							Atespace: cfg.atespace,
						},
					},
					Setup: &v1alpha1.WorkspaceSetup{
						Files: []*v1alpha1.File{{
							Path:    "warm-marker.txt",
							Content: "warm-file-ok\n",
						}},
						Commands: []string{
							"printf 'warm-cmd-ok\\n' > /workspace/warm-cmd.txt",
						},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateWorkspace(%s): %v", warmWorkspaceName, err)
		}

		ws := waitForWorkspaceReady(ctx, t, ax, cfg.atespace, warmWorkspaceName, 3*time.Minute)
		t.Logf("METRIC scenario5_workspace_prewarm=%s phase=%s", time.Since(wsStart).Round(time.Millisecond), ws.GetStatus().GetPhase())

		// Create Sandbox CR warm-sb bound to ov-proto-warm-ws.
		warmBootStart := time.Now()
		warmObj := newSandboxObject(cfg.namespace, warmSandboxName, 1, map[string]string{
			controller.AnnotationWorkspace: warmWorkspaceName,
		})
		if _, err := sbClient.Create(ctx, warmObj, metav1.CreateOptions{}); err != nil {
			t.Fatalf("creating Sandbox %s: %v", warmSandboxName, err)
		}
		warmSB := waitForSandboxState(ctx, t, sbClient, warmSandboxName, "RUNNING", "True", 3*time.Minute)
		warmCRDur := time.Since(warmBootStart)
		warmTarget := warmSB.GetAnnotations()[controller.AnnotationTarget]
		warmTaskName := warmSB.GetAnnotations()[controller.AnnotationTask]

		// Verify AX Task has spec.workspace.name == ov-proto-warm-ws and omitted spec.profile.
		axTask, err := ax.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: cfg.atespace, Name: warmTaskName})
		if err != nil {
			t.Fatalf("ax.GetTask(%s): %v", warmTaskName, err)
		}
		if got := axTask.GetSpec().GetWorkspace().GetName(); got != warmWorkspaceName {
			t.Fatalf("AX Task spec.workspace.name = %q, want %q", got, warmWorkspaceName)
		}
		if axTask.GetSpec().GetProfile() != nil {
			t.Fatalf("expected AX Task spec.profile to be nil when binding workspace, got %+v", axTask.GetSpec().GetProfile())
		}
		t.Logf("Verified AX Task %s has spec.workspace.name=%s and spec.profile=nil (ateTemplate=%s)",
			warmTaskName, warmWorkspaceName, axTask.GetStatus().GetAteTemplate().GetName())

		// Connect via taskapi and verify warm files via /workspaces -> /workspace symlink.
		tsb, err := taskapi.ConnectServer(ctx, cfg.namespace, warmSandboxName)
		if err != nil {
			t.Fatalf("taskapi.ConnectServer(%s): %v", warmSandboxName, err)
		}
		defer tsb.Close()
		warmFullDur := time.Since(warmBootStart)
		t.Logf("METRIC scenario5_warm_sb_cr=%s scenario5_warm_sb_taskapi=%s",
			warmCRDur.Round(time.Millisecond), warmFullDur.Round(time.Millisecond))

		warmTaskID := fmt.Sprintf("warm-check-%d", time.Now().Unix())
		warmRecipe := []byte(`name: e2e-warm-check
start:
  steps:
    - id: check_warm_files
      run: |
        set -eu
        test -L /workspaces
        f1="$(cat /workspaces/warm-marker.txt)"
        f2="$(cat /workspaces/warm-cmd.txt)"
        echo "WARM_MARKER=$f1 WARM_CMD=$f2"
        test "$f1" = "warm-file-ok"
        test "$f2" = "warm-cmd-ok"
`)
		err = tsb.Start(ctx, spool.Task{
			ID:          warmTaskID,
			RunName:     warmTaskID,
			Recipe:      "e2e-warm-check",
			SubmittedAt: time.Now().UTC(),
		}, warmRecipe, warmRecipe, map[string]string{}, map[string]string{"REPO_NAME": "."}, nil, nil)
		if err != nil {
			t.Fatalf("starting warm-check task: %v", err)
		}
		warmProxyURL, closeWarmProxy, err := factoryaxrouter.ForConfig(restCfg).OpenLocalProxy(ctx, warmTarget)
		if err != nil {
			t.Fatalf("OpenLocalProxy(%s): %v", warmTarget, err)
		}
		defer closeWarmProxy()
		warmEntry := waitForTaskExited(ctx, t, taskapi.NewClient(warmProxyURL, &http.Client{}), warmTaskID, 30*time.Second)
		if warmEntry.ExitCode != "0" {
			var b bytes.Buffer
			_ = tsb.Log(ctx, warmTaskID, &b)
			t.Fatalf("warm-check task exited %q, want 0; log:\n%s", warmEntry.ExitCode, b.String())
		}
		t.Logf("Verified /workspaces/warm-marker.txt and /workspaces/warm-cmd.txt present immediately from pre-warmed snapshot")
	})

	// =========================================================================
	// Scenario 6: Clean deletion & finalizer teardown
	// =========================================================================
	t.Run("Scenario6_CleanDeletion_FinalizerTeardown", func(t *testing.T) {
		for _, name := range []string{demoSandboxName, warmSandboxName} {
			if err := sbClient.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				t.Fatalf("deleting Sandbox %s: %v", name, err)
			}
		}
		for _, name := range []string{demoSandboxName, warmSandboxName} {
			waitForSandboxGone(ctx, t, sbClient, name, 2*time.Minute)
		}
		t.Logf("Verified demo-sb and warm-sb finalizers cleared and Sandbox CRs disappeared")

		// Verify zero sb-ax-overseer-proto-* tasks remain via AX API and CLI.
		listResp, err := ax.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: cfg.atespace})
		if err != nil {
			t.Fatalf("ax.ListTasks: %v", err)
		}
		prefix := "sb-" + cfg.namespace + "-"
		for _, task := range listResp.GetTasks() {
			if strings.HasPrefix(task.GetMetadata().GetName(), prefix) {
				t.Fatalf("leaked AX task still present after Sandbox deletion: %s (state=%s)",
					task.GetMetadata().GetName(), controller.FormatTaskState(task.GetStatus().GetState()))
			}
		}
		if _, err := os.Stat(cfg.axBin); err == nil {
			axOut := runCmd(t, cfg.axBin, "get", "tasks")
			t.Logf("ax get tasks after cleanup:\n%s", axOut)
			if strings.Contains(axOut, prefix) {
				t.Fatalf("ax get tasks still lists %s* task:\n%s", prefix, axOut)
			}
		}

		// Clean up ov-proto-warm-ws AX Workspace.
		if _, err := ax.DeleteWorkspace(ctx, &v1alpha1.DeleteWorkspaceRequest{
			Atespace: cfg.atespace,
			Name:     warmWorkspaceName,
		}); err != nil && status.Code(err) != codes.NotFound {
			t.Fatalf("DeleteWorkspace(%s): %v", warmWorkspaceName, err)
		}
		t.Logf("Deleted AX Workspace %s cleanly", warmWorkspaceName)
	})
}

func newSandboxObject(namespace, name string, replicas int64, annotations map[string]string) *unstructured.Unstructured {
	meta := map[string]any{
		"name":      name,
		"namespace": namespace,
		"labels": map[string]any{
			"factory.gemini.google.com/launcher": "factory",
			"factory.gemini.google.com/repo":     "demo",
			"sandbox":                            name,
		},
	}
	if len(annotations) > 0 {
		ann := make(map[string]any, len(annotations))
		for k, v := range annotations {
			ann[k] = v
		}
		meta["annotations"] = ann
	}
	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "agents.x-k8s.io/v1alpha1",
			"kind":       "Sandbox",
			"metadata":   meta,
			"spec": map[string]any{
				"replicas": replicas,
				"podTemplate": map[string]any{
					"metadata": map[string]any{
						"labels": map[string]any{"sandbox": name},
					},
					"spec": map[string]any{
						"containers": []any{
							map[string]any{
								"name":  "sandbox",
								"image": "ghcr.io/example/factory-golang:latest",
								"command": []any{
									"sh", "-c",
									"if command -v tini >/dev/null 2>&1; then exec tini -- factory daemon; fi; exec factory daemon",
								},
								"env": []any{
									map[string]any{"name": "HOME", "value": "/workspaces/.home"},
									map[string]any{"name": "GOCACHE", "value": "/workspaces/.cache/go-build"},
									map[string]any{"name": "GOMODCACHE", "value": "/workspaces/.cache/mod"},
									map[string]any{"name": "TMPDIR", "value": "/workspaces/.tmp"},
								},
							},
						},
					},
				},
			},
		},
	}
}

func waitForSandboxState(ctx context.Context, t *testing.T, sbClient dynamic.ResourceInterface, name, wantState, wantReady string, timeout time.Duration) *unstructured.Unstructured {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastState, lastReady, lastMsg string
	for {
		sb, err := sbClient.Get(ctx, name, metav1.GetOptions{})
		if err == nil {
			ann := sb.GetAnnotations()
			lastState = ann[controller.AnnotationState]
			lastReady, lastMsg = readyCondition(sb)
			if lastState == wantState && lastReady == wantReady {
				return sb
			}
			if lastState == "ERROR" || lastState == "CRASHED" {
				t.Fatalf("Sandbox %s entered terminal state %s (ready=%s msg=%q)", name, lastState, lastReady, lastMsg)
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for Sandbox %s state=%s ready=%s (last state=%q ready=%q msg=%q err=%v)",
				name, wantState, wantReady, lastState, lastReady, lastMsg, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context cancelled waiting for Sandbox %s: %v", name, ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func waitForSandboxGone(ctx context.Context, t *testing.T, sbClient dynamic.ResourceInterface, name string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		_, err := sbClient.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for Sandbox %s deletion (last err=%v)", name, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context cancelled waiting for Sandbox %s deletion: %v", name, ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func waitForAXTaskState(ctx context.Context, t *testing.T, ax v1alpha1.AXClient, atespace, name string, want v1alpha1.TaskState, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		got, err := ax.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: atespace, Name: name})
		if err == nil && got.GetStatus().GetState() == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for AX Task %s state=%s (last=%v err=%v)", name, want, got.GetStatus().GetState(), err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context cancelled waiting for AX Task %s: %v", name, ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func waitForWorkspaceReady(ctx context.Context, t *testing.T, ax v1alpha1.AXClient, atespace, name string, timeout time.Duration) *v1alpha1.Workspace {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ws, err := ax.GetWorkspace(ctx, &v1alpha1.GetWorkspaceRequest{Atespace: atespace, Name: name})
		if err == nil {
			phase := ws.GetStatus().GetPhase()
			if phase == v1alpha1.WorkspacePhaseReady {
				return ws
			}
			if phase == v1alpha1.WorkspacePhaseFailed {
				t.Fatalf("Workspace %s failed: %s", name, ws.GetStatus().GetLastSetupError())
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for Workspace %s Ready (last=%v err=%v)", name, ws.GetStatus().GetPhase(), err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context cancelled waiting for Workspace %s: %v", name, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func waitForTaskExited(ctx context.Context, t *testing.T, cli *taskapi.Client, id string, timeout time.Duration) spool.Entry {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		e, err := cli.Get(ctx, id)
		if err == nil && e.State == spool.Exited {
			return e
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for task %s to exit (last=%+v err=%v)", id, e, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context cancelled waiting for task %s: %v", id, ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func readyCondition(sb *unstructured.Unstructured) (string, string) {
	conds, _, _ := unstructured.NestedSlice(sb.Object, "status", "conditions")
	for _, raw := range conds {
		m, ok := raw.(map[string]any)
		if ok && m["type"] == controller.ConditionTypeReady {
			s, _ := m["status"].(string)
			msg, _ := m["message"].(string)
			return s, msg
		}
	}
	return "", ""
}

func getVersion(ctx context.Context, t *testing.T, baseURL string) taskapi.Version {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/version", nil)
	if err != nil {
		t.Fatalf("building /v1/version request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /v1/version: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET /v1/version status=%d body=%s", resp.StatusCode, string(b))
	}
	var v taskapi.Version
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
		t.Fatalf("decoding /v1/version: %v", err)
	}
	return v
}

func patchSandboxReplicas(ctx context.Context, t *testing.T, sbClient dynamic.ResourceInterface, name string, replicas int64) {
	t.Helper()
	patch := fmt.Sprintf(`{"spec":{"replicas":%d}}`, replicas)
	if _, err := sbClient.Patch(ctx, name, types.MergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		t.Fatalf("patching %s replicas=%d: %v", name, replicas, err)
	}
}

func patchSandboxAnnotations(ctx context.Context, t *testing.T, sbClient dynamic.ResourceInterface, name string, ann map[string]string) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"annotations": ann},
	})
	if err != nil {
		t.Fatalf("marshaling annotation patch: %v", err)
	}
	if _, err := sbClient.Patch(ctx, name, types.MergePatchType, payload, metav1.PatchOptions{}); err != nil {
		t.Fatalf("patching %s annotations: %v", name, err)
	}
}

func runCmd(t *testing.T, bin string, args ...string) string {
	t.Helper()
	cmd := exec.Command(bin, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s failed: %v\n%s", bin, strings.Join(args, " "), err, string(out))
	}
	return string(out)
}

func cleanupResources(ctx context.Context, t *testing.T, dyn dynamic.Interface, ax v1alpha1.AXClient, cfg envConfig) {
	t.Helper()
	sbClient := dyn.Resource(controller.SandboxGVR).Namespace(cfg.namespace)
	for _, name := range []string{demoSandboxName, warmSandboxName} {
		_ = sbClient.Delete(ctx, name, metav1.DeleteOptions{})
	}
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		allGone := true
		for _, name := range []string{demoSandboxName, warmSandboxName} {
			if _, err := sbClient.Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				allGone = false
				break
			}
		}
		if allGone {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	for _, name := range []string{demoSandboxName, warmSandboxName} {
		taskName := controller.TaskName(cfg.namespace, name)
		_, err := ax.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: cfg.atespace, Name: taskName})
		if err != nil && status.Code(err) != codes.NotFound && !errors.Is(err, context.Canceled) {
			t.Logf("cleanup DeleteTask(%s): %v", taskName, err)
		}
	}
	_, err := ax.DeleteWorkspace(ctx, &v1alpha1.DeleteWorkspaceRequest{Atespace: cfg.atespace, Name: warmWorkspaceName})
	if err != nil && status.Code(err) != codes.NotFound && !errors.Is(err, context.Canceled) {
		t.Logf("cleanup DeleteWorkspace(%s): %v", warmWorkspaceName, err)
	}
}
