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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Jefftree/ax-overseer/pkg/controller"
	factoryaxrouter "github.com/gke-labs/gemini-for-kubernetes-development/factory/pkg/axrouter"
	"github.com/gke-labs/gemini-for-kubernetes-development/factory/pkg/spool"
	"github.com/gke-labs/gemini-for-kubernetes-development/factory/pkg/taskapi"
	repoacpd "github.com/gke-labs/gemini-for-kubernetes-development/repo-agent/pkg/acpd"
	"github.com/gke-labs/gemini-for-kubernetes-development/repo-agent/pkg/podacpd"
	axclient "github.com/google/ax/client"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

const (
	defaultGeminiModel      = "gemini-3.8-flash"
	geminiSandboxName       = "gemini-gw-sb"
	placeholderGeminiAPIKey = "ax-gateway-placeholder"
)

func TestAXOverseerLiveGemini(t *testing.T) {
	cfg := loadEnvConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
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

	gwName := strings.TrimSpace(os.Getenv("AX_OVERSEER_E2E_GATEWAY"))
	if gwName == "" {
		t.Skip("skipping live Gemini test: set AX_OVERSEER_E2E_GATEWAY to an AX Gateway name (for example, gemini-gw) to run it")
	}
	gw, err := ax.GetGateway(ctx, &v1alpha1.GetGatewayRequest{
		Atespace: cfg.atespace,
		Name:     gwName,
	})
	if err != nil {
		t.Fatalf("getting AX Gateway %s/%s: %v", cfg.atespace, gwName, err)
	}
	t.Logf("Using AX Gateway %s/%s (%d egress rules)", cfg.atespace, gw.GetMetadata().GetName(), len(gw.GetSpec().GetEgress()))

	sbClient := dyn.Resource(controller.SandboxGVR).Namespace(cfg.namespace)
	cleanupSingleSandbox(ctx, t, sbClient, ax, cfg, geminiSandboxName)
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cleanCancel()
		cleanupSingleSandbox(cleanCtx, t, sbClient, ax, cfg, geminiSandboxName)
	})

	// 1. Create Sandbox CR bound to the AX Gateway.
	bootStart := time.Now()
	sbObj := newGatewaySandboxObject(cfg.namespace, geminiSandboxName, gwName)
	if _, err := sbClient.Create(ctx, sbObj, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating Sandbox %s: %v", geminiSandboxName, err)
	}
	sb := waitForSandboxState(ctx, t, sbClient, geminiSandboxName, "RUNNING", "True", 3*time.Minute)
	crReadyDur := time.Since(bootStart)
	ann := sb.GetAnnotations()
	target := ann[controller.AnnotationTarget]
	taskName := ann[controller.AnnotationTask]
	if target == "" || taskName == "" {
		t.Fatalf("expected non-empty target/task annotations, got %v", ann)
	}
	t.Logf("METRIC gemini_sandbox_cr_ready=%s target=%s task=%s", crReadyDur.Round(time.Millisecond), target, taskName)

	// Verify 0 Pods and 0 PVCs in namespace.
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

	// Verify AX Task has spec.gateway.name == gwName.
	axTask, err := ax.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: cfg.atespace, Name: taskName})
	if err != nil {
		t.Fatalf("ax.GetTask(%s): %v", taskName, err)
	}
	if gotGW := axTask.GetSpec().GetGateway().GetName(); gotGW != gwName {
		t.Fatalf("AX Task %s spec.gateway.name = %q, want %q", taskName, gotGW, gwName)
	}
	t.Logf("Verified 0 Pods, 0 PVCs, and AX Task %s spec.gateway.name=%s", taskName, gwName)

	// Connect via taskapi.
	tsb, err := taskapi.ConnectServer(ctx, cfg.namespace, geminiSandboxName)
	if err != nil {
		t.Fatalf("taskapi.ConnectServer(%s/%s): %v", cfg.namespace, geminiSandboxName, err)
	}
	defer tsb.Close()
	t.Logf("METRIC gemini_sandbox_boot_to_taskapi=%s", time.Since(bootStart).Round(time.Millisecond))

	baseURL, closeProxy, err := factoryaxrouter.ForConfig(restCfg).OpenLocalProxy(ctx, target)
	if err != nil {
		t.Fatalf("OpenLocalProxy(%s): %v", target, err)
	}
	defer closeProxy()
	directClient := taskapi.NewClient(baseURL, &http.Client{})

	geminiModel := envOr("AX_OVERSEER_E2E_GEMINI_MODEL", defaultGeminiModel)
	modelArgs := ""
	if geminiModel != "" && geminiModel != "default" {
		modelArgs = fmt.Sprintf("-m %q ", geminiModel)
	}
	t.Logf("Using Gemini CLI model=%q (override with AX_OVERSEER_E2E_GEMINI_MODEL)", geminiModel)

	// 2. Multi-step recipe via taskapi with ONLY a dummy placeholder GEMINI_API_KEY.
	taskID := fmt.Sprintf("live-gemini-%d", time.Now().Unix())
	recipeYAML := []byte(fmt.Sprintf(`name: e2e-live-gemini
start:
  steps:
    - id: secret_isolation
      run: |
        set -eu
        echo "STEP_A_START"
        test "${GEMINI_API_KEY:-}" = "%s"
        for kv in $(env | grep -E 'API_KEY=' || true); do
          case "$kv" in
            GEMINI_API_KEY=%s) ;;
            *) echo "FAIL: unexpected API key env var in sandbox: ${kv%%%%=*}" >&2; exit 1 ;;
          esac
        done
        for v in SSL_CERT_FILE CURL_CA_BUNDLE NODE_EXTRA_CA_CERTS GIT_SSL_CAINFO; do
          val="$(printenv "$v" || true)"
          echo "CA_ENV $v=$val"
          test "$val" = "/run/ate/egress-trust-bundle/trust-bundle.pem"
        done
        test -r /run/ate/egress-trust-bundle/trust-bundle.pem
        echo "SECRET_ISOLATION_OK"
    - id: egress_block
      run: |
        set -eu
        echo "STEP_B_START"
        if curl -sS --max-time 5 https://example.com >/tmp/example.out 2>/tmp/example.err; then
          echo "FAIL: https://example.com unexpectedly succeeded" >&2
          cat /tmp/example.out >&2
          exit 1
        fi
        echo "EGRESS_BLOCK_OK: $(tr '\n' ' ' </tmp/example.err)"
    - id: github_clone
      run: |
        set -eu
        echo "STEP_C_START"
        t0=$(date +%%s%%3N)
        rm -rf /workspaces/repo
        git clone --depth 1 https://github.com/octocat/Hello-World.git /workspaces/repo
        test -s /workspaces/repo/README
        t1=$(date +%%s%%3N)
        echo "CLONE_OK elapsed_ms=$((t1 - t0)) readme=$(cat /workspaces/repo/README)"
    - id: gemini_cli
      run: |
        set -eu
        echo "STEP_D_START"
        cd /workspaces/repo
        mkdir -p "$HOME"
        t0=$(date +%%s%%3N)
        rc=0
        GEMINI_CLI_TRUST_WORKSPACE=true gemini %s-y -p "Use file tools to read README in the current directory and write SUMMARY.md with one concise sentence quoting the exact contents of README. Also reply with that same sentence." >"$TASK_DIR/gemini-cli.stdout.txt" 2>"$TASK_DIR/gemini-cli.stderr.txt" || rc=$?
        t1=$(date +%%s%%3N)
        echo "GEMINI_CLI_EXIT_CODE=$rc GEMINI_CLI_ELAPSED_MS=$((t1 - t0))"
        echo "=== gemini-cli stdout ==="
        cat "$TASK_DIR/gemini-cli.stdout.txt"
        echo "=== gemini-cli stderr ==="
        cat "$TASK_DIR/gemini-cli.stderr.txt"
        if [ "$rc" -ne 0 ]; then
          exit "$rc"
        fi
        test -s /workspaces/repo/SUMMARY.md
        echo "=== SUMMARY.md ==="
        cat /workspaces/repo/SUMMARY.md
        grep -qi "Hello World" /workspaces/repo/SUMMARY.md
        python3 - "$TASK_DIR/task-output.yaml" "$TASK_DIR/gemini-cli.stdout.txt" /workspaces/repo/README /workspaces/repo/SUMMARY.md <<'PY'
        import json, sys
        out_path, stdout_path, readme_path, summary_path = sys.argv[1:5]
        readme = open(readme_path).read().strip()
        summary = open(summary_path).read().strip()
        reply = open(stdout_path).read().strip()
        with open(out_path, "w") as f:
            f.write(f"status: passed\n")
            f.write(f"readme: {json.dumps(readme)}\n")
            f.write(f"summary_md: {json.dumps(summary)}\n")
            f.write(f"gemini_reply: {json.dumps(reply)}\n")
        PY
        echo "GEMINI_CLI_OK"
`, placeholderGeminiAPIKey, placeholderGeminiAPIKey, modelArgs))

	recipeStart := time.Now()
	err = tsb.Start(ctx, spool.Task{
		ID:          taskID,
		RunName:     taskID,
		Recipe:      "e2e-live-gemini",
		SubmittedAt: time.Now().UTC(),
	}, recipeYAML, recipeYAML, map[string]string{}, map[string]string{
		"REPO_NAME":      ".",
		"GEMINI_API_KEY": placeholderGeminiAPIKey,
	}, nil, nil)
	if err != nil {
		t.Fatalf("starting live-gemini task: %v", err)
	}

	entry := waitForTaskExited(ctx, t, directClient, taskID, 4*time.Minute)
	recipeDur := time.Since(recipeStart)
	var logBuf bytes.Buffer
	if lerr := tsb.Log(ctx, taskID, &logBuf); lerr != nil {
		t.Logf("warning reading task log: %v", lerr)
	}
	t.Logf("METRIC live_gemini_recipe_total=%s exit_code=%q\n--- task log ---\n%s",
		recipeDur.Round(time.Millisecond), entry.ExitCode, logBuf.String())
	if entry.ExitCode != "0" {
		t.Fatalf("live-gemini recipe exited %q, want 0", entry.ExitCode)
	}

	files, err := tsb.Files(ctx, taskID)
	if err != nil {
		t.Fatalf("tsb.Files(%s): %v", taskID, err)
	}
	if !slices.Contains(files, "task-output.yaml") {
		t.Fatalf("task-output.yaml missing from files %v", files)
	}
	taskOutBytes, err := tsb.ReadFile(ctx, taskID, "task-output.yaml")
	if err != nil {
		t.Fatalf("tsb.ReadFile(task-output.yaml): %v", err)
	}
	taskOut := string(taskOutBytes)
	t.Logf("task-output.yaml:\n%s", taskOut)
	if !strings.Contains(taskOut, "status: passed") || !strings.Contains(strings.ToLower(taskOut), "hello world") {
		t.Fatalf("unexpected task-output.yaml contents:\n%s", taskOut)
	}

	// 3. Test real factory recipe engine native `ask:` step (factory recipe exec -> DaemonSession -> acpd -> gemini --acp).
	t.Run("FactoryRecipe_NativeAsk", func(t *testing.T) {
		askTaskID := fmt.Sprintf("live-ask-%d", time.Now().Unix())
		askRecipeYAML := []byte(`name: e2e-live-gemini-ask
start:
  steps:
    - id: summarize_acp
      ask: |
        Read README in the repository and create SUMMARY_ACP.md with one concise sentence quoting the exact text of README. Reply with that same sentence.
      capture: ask-reply.txt
    - id: verify_acp
      run: |
        set -eu
        test -s /workspaces/repo/SUMMARY_ACP.md
        grep -qi "Hello World" /workspaces/repo/SUMMARY_ACP.md
        echo "SUMMARY_ACP=$(cat /workspaces/repo/SUMMARY_ACP.md)"
`)
		askEnv := map[string]string{
			"REPO_NAME":      "repo",
			"ENGINE":         "gemini",
			"GEMINI_API_KEY": placeholderGeminiAPIKey,
		}
		if geminiModel != "" {
			askEnv["MODELS"] = geminiModel
		}
		askStart := time.Now()
		err := tsb.Start(ctx, spool.Task{
			ID:          askTaskID,
			RunName:     askTaskID,
			Recipe:      "e2e-live-gemini-ask",
			SubmittedAt: time.Now().UTC(),
		}, askRecipeYAML, askRecipeYAML, map[string]string{}, askEnv, nil, nil)
		if err != nil {
			t.Fatalf("starting factory native ask task: %v", err)
		}
		askEntry := waitForTaskExited(ctx, t, directClient, askTaskID, 3*time.Minute)
		askDur := time.Since(askStart)
		var askLog bytes.Buffer
		_ = tsb.Log(ctx, askTaskID, &askLog)
		t.Logf("METRIC factory_native_ask_recipe=%s exit_code=%q\n--- ask task log ---\n%s",
			askDur.Round(time.Millisecond), askEntry.ExitCode, askLog.String())
		if askEntry.ExitCode != "0" {
			t.Fatalf("factory native ask recipe exited %q, want 0", askEntry.ExitCode)
		}
		replyBytes, err := tsb.ReadFile(ctx, askTaskID, "ask-reply.txt")
		if err != nil {
			t.Fatalf("ReadFile(ask-reply.txt): %v", err)
		}
		replyStr := strings.TrimSpace(string(replyBytes))
		t.Logf("factory native ask captured reply: %q", replyStr)
		if !strings.Contains(strings.ToLower(replyStr), "hello world") {
			t.Fatalf("ask-reply.txt %q does not reference Hello World", replyStr)
		}
	})

	// 4. Test live acpd session over podacpd.Dialer (POST /v1/sessions with engine=gemini + placeholder key).
	t.Run("ACPD_Gemini_Session", func(t *testing.T) {
		acpdStart := time.Now()
		dialer := podacpd.New(restCfg)
		defer dialer.Close()

		acpdClient, ok := dialer.SessionsForSandbox(ctx, sb, nil)
		if !ok || acpdClient == nil {
			t.Fatalf("podacpd.Dialer.SessionsForSandbox returned ok=%v client=%v", ok, acpdClient)
		}

		sessionID := fmt.Sprintf("live-acpd-%d", time.Now().Unix())
		sess, err := acpdClient.CreateSession(ctx, repoacpd.CreateSessionRequest{
			ID:          sessionID,
			Engine:      repoacpd.EngineGemini,
			CWD:         "/workspaces/repo",
			Mode:        repoacpd.ModeYolo,
			AutoApprove: true,
		}, placeholderGeminiAPIKey)
		if err != nil {
			t.Fatalf("acpd CreateSession(%s): %v", sessionID, err)
		}
		defer func() {
			delCtx, delCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer delCancel()
			_ = acpdClient.DeleteSession(delCtx, sessionID)
		}()
		createDur := time.Since(acpdStart)
		t.Logf("METRIC acpd_session_create=%s mode=%q modeError=%q availableModes=%d",
			createDur.Round(time.Millisecond), sess.Mode, sess.ModeError, len(sess.AvailableModes))

		promptStart := time.Now()
		offset, err := acpdClient.Prompt(ctx, sessionID, "Read /workspaces/repo/README and reply in one plain sentence quoting its exact contents.")
		if err != nil {
			t.Fatalf("acpd Prompt(%s): %v", sessionID, err)
		}

		followCtx, followCancel := context.WithTimeout(ctx, 3*time.Minute)
		defer followCancel()

		var (
			replyBuf   strings.Builder
			stopReason string
			errMsg     string
			eventKinds []string
		)
		errTurnDone := errors.New("turn done")
		_, followErr := acpdClient.Follow(followCtx, sessionID, offset, func(ev repoacpd.Event) error {
			eventKinds = append(eventKinds, ev.Kind)
			switch ev.Kind {
			case "agent_message_chunk":
				var chunk struct {
					Content struct {
						Type string `json:"type"`
						Text string `json:"text"`
					} `json:"content"`
				}
				if json.Unmarshal(ev.Data, &chunk) == nil && chunk.Content.Type == "text" {
					replyBuf.WriteString(chunk.Content.Text)
				}
			case repoacpd.KindError:
				var e repoacpd.ErrorData
				_ = json.Unmarshal(ev.Data, &e)
				errMsg = fmt.Sprintf("%s (log=%s)", e.Message, e.Log)
				return errTurnDone
			case repoacpd.KindTurnEnd:
				var te repoacpd.TurnEndData
				_ = json.Unmarshal(ev.Data, &te)
				stopReason = te.StopReason
				return errTurnDone
			}
			return nil
		})
		if followErr != nil && !errors.Is(followErr, errTurnDone) {
			t.Fatalf("acpd Follow(%s): %v (events=%v)", sessionID, followErr, eventKinds)
		}
		promptDur := time.Since(promptStart)
		reply := strings.TrimSpace(replyBuf.String())
		t.Logf("METRIC acpd_prompt_turn=%s stopReason=%q events=%d reply=%q",
			promptDur.Round(time.Millisecond), stopReason, len(eventKinds), reply)
		if errMsg != "" {
			t.Fatalf("acpd session error: %s", errMsg)
		}
		if stopReason != "end_turn" {
			t.Fatalf("acpd stopReason = %q, want end_turn (reply=%q)", stopReason, reply)
		}
		if !strings.Contains(strings.ToLower(reply), "hello world") {
			t.Fatalf("acpd reply %q does not reference Hello World from README", reply)
		}
	})

	// 4. Cleanly delete the Sandbox CR and verify AX Task teardown.
	if err := sbClient.Delete(ctx, geminiSandboxName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("deleting Sandbox %s: %v", geminiSandboxName, err)
	}
	waitForSandboxGone(ctx, t, sbClient, geminiSandboxName, 2*time.Minute)
	if _, err := ax.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: cfg.atespace, Name: taskName}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected AX Task %s to be deleted after Sandbox removal, got err=%v", taskName, err)
	}
	t.Logf("Verified %s and AX Task %s cleaned up cleanly", geminiSandboxName, taskName)
}

func newGatewaySandboxObject(namespace, name, gatewayName string) *unstructured.Unstructured {
	obj := newSandboxObject(namespace, name, 1, map[string]string{
		controller.AnnotationGateway: gatewayName,
	})
	containers, _, _ := unstructured.NestedSlice(obj.Object, "spec", "podTemplate", "spec", "containers")
	if len(containers) > 0 {
		if c, ok := containers[0].(map[string]any); ok {
			c["resources"] = map[string]any{
				"limits": map[string]any{
					"cpu":    "2",
					"memory": "2Gi",
				},
			}
			_ = unstructured.SetNestedSlice(obj.Object, containers, "spec", "podTemplate", "spec", "containers")
		}
	}
	return obj
}

func cleanupSingleSandbox(ctx context.Context, t *testing.T, sbClient dynamic.ResourceInterface, ax v1alpha1.AXClient, cfg envConfig, name string) {
	t.Helper()
	_ = sbClient.Delete(ctx, name, metav1.DeleteOptions{})
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := sbClient.Get(ctx, name, metav1.GetOptions{}); apierrors.IsNotFound(err) {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	taskName := controller.TaskName(cfg.namespace, name)
	_, err := ax.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: cfg.atespace, Name: taskName})
	if err != nil && status.Code(err) != codes.NotFound && !errors.Is(err, context.Canceled) {
		t.Logf("cleanup DeleteTask(%s): %v", taskName, err)
	}
}
