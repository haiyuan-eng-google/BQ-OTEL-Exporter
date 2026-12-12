// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package repocheck // import "github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/tools/repocheck"

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/testsupport"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/tools/internal/contribcheck"
)

const (
	contribVerifyWorkflowPath = ".github/workflows/contrib-verify.yml"
	contribVerifyScriptPath   = "scripts/verify_contrib_gates.sh"
)

type contribVerifyInput struct {
	Type     string `yaml:"type"`
	Required bool   `yaml:"required"`
	Default  any    `yaml:"default"`
}

type contribVerifyWorkflow struct {
	Name string         `yaml:"name"`
	On   map[string]any `yaml:"on"`
	// Decoded separately per trigger in validator to ensure no unintended
	// triggers slip through.
	Permissions map[string]string `yaml:"permissions"`
	Concurrency struct {
		Group            string `yaml:"group"`
		CancelInProgress string `yaml:"cancel-in-progress"`
	} `yaml:"concurrency"`
	Env      map[string]string `yaml:"env"`
	Defaults struct {
		Run struct {
			Shell            string `yaml:"shell"`
			WorkingDirectory string `yaml:"working-directory"`
		} `yaml:"run"`
	} `yaml:"defaults"`
	Jobs map[string]contribVerifyJob `yaml:"jobs"`
}

type contribVerifyJob struct {
	If              string            `yaml:"if"`
	Permissions     map[string]string `yaml:"permissions"`
	Env             map[string]string `yaml:"env"`
	Container       any               `yaml:"container"`
	ContinueOnError any               `yaml:"continue-on-error"`
	Defaults        struct {
		Run struct {
			Shell            string `yaml:"shell"`
			WorkingDirectory string `yaml:"working-directory"`
		} `yaml:"run"`
	} `yaml:"defaults"`
	Steps []contribVerifyStep `yaml:"steps"`
}

type contribVerifyStep struct {
	ID               string            `yaml:"id"`
	Name             string            `yaml:"name"`
	Uses             string            `yaml:"uses"`
	If               string            `yaml:"if"`
	Shell            string            `yaml:"shell"`
	WorkingDirectory string            `yaml:"working-directory"`
	ContinueOnError  any               `yaml:"continue-on-error"`
	Env              map[string]string `yaml:"env"`
	With             map[string]any    `yaml:"with"`
	Run              string            `yaml:"run"`
}

var (
	fullSHAPinRE = regexp.MustCompile(`^[^@\s]+@[0-9a-f]{40}$`)
	// weeklyCronRE matches one weekly schedule: minute 0-59, hour 0-23, every
	// day of the month and every month, and a single day of the week 0-6.
	weeklyCronRE = regexp.MustCompile(`^[0-5]?[0-9]\s+(?:[01]?[0-9]|2[0-3])\s+\*\s+\*\s+[0-6]$`)
	// workflowExprRE captures the body of each ${{ ... }} expression.
	workflowExprRE = regexp.MustCompile(`\$\{\{(.*?)\}\}`)
	requiredPRPath = []string{
		"go.mod",
		"go.sum",
		"metadata.yaml",
		"*.go",
		"internal/**",
		"tools/internal/contribcheck/**",
		"docs/upstream/**",
		"scripts/verify_contrib_gates.sh",
		".github/workflows/contrib-verify.yml",
	}

	// contribVerifyResolveMainScript lists the exact commands of the
	// floating-main resolve-main step. Comments and blank lines are ignored, so
	// a strict pattern left in a comment cannot stand in for a loosened live
	// check, and an extra command (an early exit, another git call) fails.
	contribVerifyResolveMainScript = []string{
		`set -euo pipefail`,
		`refs="$(git ls-remote --heads https://github.com/open-telemetry/opentelemetry-collector-contrib.git refs/heads/main)"`,
		`sha="$(awk '$2 == "refs/heads/main" { print $1 }' <<<"${refs}")"`,
		`if [[ ! "${sha}" =~ ^[0-9a-f]{40}$ ]]; then`,
		`printf 'ERROR: failed to resolve a single 40-char opentelemetry-collector-contrib refs/heads/main SHA (got %q)\n' "${sha}" >&2`,
		`exit 1`,
		`fi`,
		`printf 'contrib_sha=%s\n' "${sha}" >> "${GITHUB_OUTPUT}"`,
	}

	// contribVerifyDriftReportScript lists the exact commands of the
	// floating-main report-drift step, compared the same way.
	contribVerifyDriftReportScript = []string{
		`set -euo pipefail`,
		`if [[ "${CONTRIB_SHA:-}" =~ ^[0-9a-f]{40}$ ]]; then`,
		`msg="The floating-main sweep failed against opentelemetry-collector-contrib main ${CONTRIB_SHA}."`,
		`else`,
		`msg="opentelemetry-collector-contrib main was not resolved, so the staged contrib gates did not run."`,
		`fi`,
		`msg="${msg} This job is continue-on-error, so its failure does not fail the workflow run; see this job's log and any contrib-verify-floating-main-logs artifact."`,
		`printf '::warning title=Floating contrib main drift::%s\n' "${msg}"`,
		`printf '### Floating contrib main drift\n\n%s\n' "${msg}" >> "${GITHUB_STEP_SUMMARY}"`,
	}
)

// shellStatements returns the trimmed lines of a run script, skipping blank
// lines and full-line comments.
func shellStatements(script string) []string {
	var out []string
	for _, line := range strings.Split(script, "\n") {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") {
			out = append(out, line)
		}
	}
	return out
}

// diffShellStatements describes the first difference between got and want, or
// returns "" when they are equal.
func diffShellStatements(got, want []string) string {
	for i := range min(len(got), len(want)) {
		if got[i] != want[i] {
			return fmt.Sprintf("statement %d is %q, want %q", i+1, got[i], want[i])
		}
	}
	switch {
	case len(got) > len(want):
		return fmt.Sprintf("has extra statement %d %q", len(want)+1, got[len(want)])
	case len(got) < len(want):
		return fmt.Sprintf("is missing statement %d %q", len(got)+1, want[len(got)])
	}
	return ""
}

// workflowExpressions returns the trimmed body of every ${{ ... }} expression
// in s.
func workflowExpressions(s string) []string {
	var out []string
	for _, m := range workflowExprRE.FindAllStringSubmatch(s, -1) {
		out = append(out, strings.TrimSpace(m[1]))
	}
	return out
}

func validateContribVerifyWorkflow(raw []byte) error {
	var wf contribVerifyWorkflow
	if err := yaml.Unmarshal(raw, &wf); err != nil {
		return fmt.Errorf("unmarshal workflow YAML: %w", err)
	}
	wantTriggers := []string{"pull_request", "schedule", "workflow_dispatch"}
	if len(wf.On) != len(wantTriggers) {
		return fmt.Errorf("workflow triggers = %v, want strictly %v", wf.On, wantTriggers)
	}
	for _, trig := range wantTriggers {
		if _, ok := wf.On[trig]; !ok {
			return fmt.Errorf("missing %s trigger", trig)
		}
	}

	// Validate pull_request path filters. Decode strictly: any key besides
	// paths (branches, paths-ignore, types, ...) can stop the PR gate from
	// running, so it must fail validation rather than be ignored.
	prBytes, err := yaml.Marshal(wf.On["pull_request"])
	if err != nil {
		return fmt.Errorf("marshal pull_request trigger: %w", err)
	}
	var prTrig struct {
		Paths []string `yaml:"paths"`
	}
	prDec := yaml.NewDecoder(bytes.NewReader(prBytes))
	prDec.KnownFields(true)
	if err := prDec.Decode(&prTrig); err != nil {
		return fmt.Errorf("pull_request trigger must set only paths: %w", err)
	}
	if len(prTrig.Paths) == 0 {
		return fmt.Errorf("pull_request trigger must define path filters")
	}
	for _, p := range prTrig.Paths {
		if strings.HasPrefix(strings.TrimSpace(p), "!") {
			return fmt.Errorf("pull_request.paths entry %q is negated; '!' entries can exclude the gate's inputs, want only positive filters", p)
		}
	}
	for _, reqPath := range requiredPRPath {
		if !slices.Contains(prTrig.Paths, reqPath) {
			return fmt.Errorf("pull_request.paths missing required filter %q (got %v)", reqPath, prTrig.Paths)
		}
	}

	// Validate weekly schedule cron.
	schedBytes, err := yaml.Marshal(wf.On["schedule"])
	if err != nil {
		return fmt.Errorf("marshal schedule trigger: %w", err)
	}
	var schedEntries []struct {
		Cron string `yaml:"cron"`
	}
	if err := yaml.Unmarshal(schedBytes, &schedEntries); err != nil {
		return fmt.Errorf("unmarshal schedule trigger: %w", err)
	}
	if len(schedEntries) != 1 || !weeklyCronRE.MatchString(strings.TrimSpace(schedEntries[0].Cron)) {
		return fmt.Errorf("schedule trigger = %+v, want single weekly cron expression", schedEntries)
	}

	// Validate workflow_dispatch inputs.
	dispatchBytes, err := yaml.Marshal(wf.On["workflow_dispatch"])
	if err != nil {
		return fmt.Errorf("marshal workflow_dispatch: %w", err)
	}
	var dispatch struct {
		Inputs map[string]contribVerifyInput `yaml:"inputs"`
	}
	if err := yaml.Unmarshal(dispatchBytes, &dispatch); err != nil {
		return fmt.Errorf("unmarshal workflow_dispatch inputs: %w", err)
	}
	for _, name := range []string{"contrib_sha", "library_version", "use_local_checkout"} {
		if _, exists := dispatch.Inputs[name]; !exists {
			return fmt.Errorf("missing workflow_dispatch input %q", name)
		}
	}
	if got := fmt.Sprint(dispatch.Inputs["contrib_sha"].Default); got != contribcheck.PinnedCommit {
		return fmt.Errorf("contrib_sha default = %q, want %q", got, contribcheck.PinnedCommit)
	}
	if got := fmt.Sprint(dispatch.Inputs["library_version"].Default); got != contribcheck.LibraryVersion {
		return fmt.Errorf("library_version default = %q, want %q", got, contribcheck.LibraryVersion)
	}
	useLocal := dispatch.Inputs["use_local_checkout"]
	if useLocal.Type != "boolean" || useLocal.Default != false {
		return fmt.Errorf("use_local_checkout = %+v, want boolean defaulting to false", useLocal)
	}

	if len(wf.Permissions) != 1 || wf.Permissions["contents"] != "read" {
		return fmt.Errorf("top-level permissions = %v, want strictly {contents: read}", wf.Permissions)
	}
	if strings.TrimSpace(wf.Concurrency.Group) == "" {
		return fmt.Errorf("workflow concurrency.group must be set")
	}
	// Each of these must be a whole ${{ }} expression of its own, so runs of
	// different events or refs never share a group (and a PR push can never
	// cancel a scheduled, dispatched, or other PR's run).
	groupExprs := workflowExpressions(wf.Concurrency.Group)
	for _, want := range []string{"github.event_name", "github.ref"} {
		if !slices.Contains(groupExprs, want) {
			return fmt.Errorf("workflow concurrency.group = %q, want it to include ${{ %s }}", wf.Concurrency.Group, want)
		}
	}
	if got := strings.TrimSpace(wf.Concurrency.CancelInProgress); got != "${{ github.event_name == 'pull_request' }}" {
		return fmt.Errorf("workflow concurrency.cancel-in-progress = %q, want PR-only cancel expression", got)
	}
	if len(wf.Env) > 0 {
		return fmt.Errorf("workflow env = %v, want empty", wf.Env)
	}
	if defShell := strings.TrimSpace(wf.Defaults.Run.Shell); defShell != "" && defShell != "bash" {
		return fmt.Errorf("workflow defaults.run.shell = %q, want empty or bash", defShell)
	}
	if defWD := strings.TrimSpace(wf.Defaults.Run.WorkingDirectory); defWD != "" {
		return fmt.Errorf("workflow defaults.run.working-directory = %q, want empty", defWD)
	}

	type jobSpec struct {
		wantIf              string
		wantContinueOnError bool
		expectResolveMain   bool
		expectDriftReport   bool
		wantContribSHAExpr  string
		wantLibraryVerExpr  string
		wantUseLocalExpr    string
		wantUploadIf        []string
	}
	expectedJobs := map[string]jobSpec{
		"verify-contrib-gates": {
			wantIf:              "github.event_name == 'workflow_dispatch'",
			wantContinueOnError: false,
			expectResolveMain:   false,
			wantContribSHAExpr:  "${{ inputs.contrib_sha }}",
			wantLibraryVerExpr:  "${{ inputs.library_version }}",
			wantUseLocalExpr:    "${{ inputs.use_local_checkout }}",
			wantUploadIf:        []string{"always()", "${{ always() }}"},
		},
		"verify-contrib-gates-pr": {
			wantIf:              "github.event_name == 'pull_request'",
			wantContinueOnError: false,
			expectResolveMain:   false,
			wantContribSHAExpr:  contribcheck.PinnedCommit,
			wantLibraryVerExpr:  contribcheck.LibraryVersion,
			wantUseLocalExpr:    "true",
			wantUploadIf:        []string{"always()", "${{ always() }}"},
		},
		"verify-contrib-floating-main": {
			wantIf:              "github.event_name == 'schedule'",
			wantContinueOnError: true,
			expectResolveMain:   true,
			expectDriftReport:   true,
			wantContribSHAExpr:  "${{ steps.resolve-main.outputs.contrib_sha }}",
			wantLibraryVerExpr:  contribcheck.LibraryVersion,
			wantUseLocalExpr:    "true",
			wantUploadIf: []string{
				"always() && steps.resolve-main.outcome == 'success'",
				"${{ always() && steps.resolve-main.outcome == 'success' }}",
			},
		},
	}
	wantDriftReportEnv := map[string]string{"CONTRIB_SHA": "${{ steps.resolve-main.outputs.contrib_sha }}"}

	if len(wf.Jobs) != len(expectedJobs) {
		return fmt.Errorf("workflow defines %d jobs, want %d", len(wf.Jobs), len(expectedJobs))
	}
	for jobID := range expectedJobs {
		if _, ok := wf.Jobs[jobID]; !ok {
			return fmt.Errorf("missing required job %q", jobID)
		}
	}

	for jobID, job := range wf.Jobs {
		spec, ok := expectedJobs[jobID]
		if !ok {
			return fmt.Errorf("unexpected job %q", jobID)
		}
		if gotIf := strings.TrimSpace(job.If); gotIf != spec.wantIf {
			return fmt.Errorf("job %q if = %q, want %q", jobID, gotIf, spec.wantIf)
		}
		if len(job.Permissions) > 0 {
			return fmt.Errorf("job %q overrides permissions %v", jobID, job.Permissions)
		}
		if len(job.Env) > 0 {
			return fmt.Errorf("job %q sets env %v, want empty", jobID, job.Env)
		}
		if job.Container != nil {
			return fmt.Errorf("job %q sets container %v, want nil", jobID, job.Container)
		}
		if spec.wantContinueOnError {
			if job.ContinueOnError != true {
				return fmt.Errorf("job %q continue-on-error = %v, want true (must be non-blocking)", jobID, job.ContinueOnError)
			}
		} else if job.ContinueOnError != nil && job.ContinueOnError != false {
			return fmt.Errorf("job %q sets continue-on-error = %v", jobID, job.ContinueOnError)
		}
		if jobShell := strings.TrimSpace(job.Defaults.Run.Shell); jobShell != "" && jobShell != "bash" {
			return fmt.Errorf("job %q defaults.run.shell = %q, want empty or bash", jobID, jobShell)
		}
		if jobWD := strings.TrimSpace(job.Defaults.Run.WorkingDirectory); jobWD != "" {
			return fmt.Errorf("job %q defaults.run.working-directory = %q, want empty", jobID, jobWD)
		}

		checkoutIdx, setupGoIdx, resolveIdx, scriptIdx, uploadIdx, reportIdx := -1, -1, -1, -1, -1, -1
		var verifyLogDir, uploadPath string
		for i, step := range job.Steps {
			if strings.Contains(step.Run, "${{") {
				return fmt.Errorf("job %q step %d (%q) interpolates ${{ inside run", jobID, i, step.Name)
			}
			if step.ContinueOnError != nil && step.ContinueOnError != false {
				return fmt.Errorf("job %q step %d (%q) sets continue-on-error = %v", jobID, i, step.Name, step.ContinueOnError)
			}
			if stepShell := strings.TrimSpace(step.Shell); stepShell != "" && stepShell != "bash" {
				return fmt.Errorf("job %q step %d (%q) sets custom shell %q, want empty or bash", jobID, i, step.Name, stepShell)
			}
			if stepWD := strings.TrimSpace(step.WorkingDirectory); stepWD != "" {
				return fmt.Errorf("job %q step %d (%q) sets working-directory %q, want empty", jobID, i, step.Name, stepWD)
			}
			if step.Uses != "" {
				if !fullSHAPinRE.MatchString(step.Uses) {
					return fmt.Errorf("job %q step %d uses unpinned action %q", jobID, i, step.Uses)
				}
				switch {
				case strings.HasPrefix(step.Uses, "actions/checkout@"):
					if strings.TrimSpace(step.If) != "" {
						return fmt.Errorf("job %q checkout step sets conditional if %q", jobID, step.If)
					}
					if len(step.With) != 1 || step.With["persist-credentials"] != false {
						return fmt.Errorf("job %q checkout step with = %v, want strictly {persist-credentials: false}", jobID, step.With)
					}
					checkoutIdx = i
				case strings.HasPrefix(step.Uses, "actions/setup-go@"):
					if strings.TrimSpace(step.If) != "" {
						return fmt.Errorf("job %q setup-go step sets conditional if %q", jobID, step.If)
					}
					setupGoIdx = i
					if got := fmt.Sprint(step.With["go-version"]); got != "1.27.5" {
						return fmt.Errorf("job %q setup-go go-version = %q, want 1.27.5", jobID, got)
					}
				case strings.HasPrefix(step.Uses, "actions/upload-artifact@"):
					ifCond := strings.TrimSpace(step.If)
					if !slices.Contains(spec.wantUploadIf, ifCond) {
						return fmt.Errorf("job %q upload-artifact if = %q, want one of %v", jobID, ifCond, spec.wantUploadIf)
					}
					uploadIdx = i
					rawPath, ok := step.With["path"]
					if !ok {
						return fmt.Errorf("job %q upload-artifact step missing path", jobID)
					}
					pathStr, ok := rawPath.(string)
					if !ok || strings.TrimSpace(pathStr) == "" {
						return fmt.Errorf("job %q upload-artifact step missing path", jobID)
					}
					uploadPath = strings.TrimSpace(pathStr)
					if got := fmt.Sprint(step.With["if-no-files-found"]); got != "error" {
						return fmt.Errorf("job %q upload-artifact if-no-files-found = %q, want \"error\"", jobID, got)
					}
				default:
					return fmt.Errorf("job %q step %d uses unexpected action %q", jobID, i, step.Uses)
				}
			}
			switch {
			case spec.expectResolveMain && step.ID == "resolve-main":
				if strings.TrimSpace(step.If) != "" {
					return fmt.Errorf("job %q resolve-main step sets conditional if %q", jobID, step.If)
				}
				// Env such as PATH or GIT_* could swap the git binary, remote,
				// or config that ls-remote uses.
				if len(step.Env) != 0 {
					return fmt.Errorf("job %q resolve-main step sets env %v, want none", jobID, step.Env)
				}
				if diff := diffShellStatements(shellStatements(step.Run), contribVerifyResolveMainScript); diff != "" {
					return fmt.Errorf("job %q resolve-main step script %s (comments and blank lines are ignored)", jobID, diff)
				}
				resolveIdx = i
			case spec.expectDriftReport && step.ID == "report-drift":
				if ifCond := strings.TrimSpace(step.If); ifCond != "failure()" && ifCond != "${{ failure() }}" {
					return fmt.Errorf("job %q report-drift step if = %q, want failure()", jobID, ifCond)
				}
				if !maps.Equal(step.Env, wantDriftReportEnv) {
					return fmt.Errorf("job %q report-drift step env = %v, want strictly %v", jobID, step.Env, wantDriftReportEnv)
				}
				if diff := diffShellStatements(shellStatements(step.Run), contribVerifyDriftReportScript); diff != "" {
					return fmt.Errorf("job %q report-drift step script %s (comments and blank lines are ignored)", jobID, diff)
				}
				reportIdx = i
			case strings.Contains(step.Run, "scripts/verify_contrib_gates.sh"):
				if strings.TrimSpace(step.Run) != "./scripts/verify_contrib_gates.sh" {
					return fmt.Errorf("job %q verify step run = %q, want exact \"./scripts/verify_contrib_gates.sh\"", jobID, step.Run)
				}
				if strings.TrimSpace(step.If) != "" {
					return fmt.Errorf("job %q verify step sets conditional if %q", jobID, step.If)
				}
				scriptIdx = i
				expectedEnvKeys := []string{"CONTRIB_SHA", "LIBRARY_VERSION", "USE_LOCAL_CHECKOUT", "WORK_DIR", "LOG_DIR"}
				for _, envKey := range expectedEnvKeys {
					if strings.TrimSpace(step.Env[envKey]) == "" {
						return fmt.Errorf("job %q verify step missing env %s", jobID, envKey)
					}
				}
				if len(step.Env) != len(expectedEnvKeys) {
					return fmt.Errorf("job %q verify step env has %d keys (%v), want strictly %v", jobID, len(step.Env), step.Env, expectedEnvKeys)
				}
				for _, binding := range []struct {
					envKey   string
					wantExpr string
				}{
					{"CONTRIB_SHA", spec.wantContribSHAExpr},
					{"LIBRARY_VERSION", spec.wantLibraryVerExpr},
					{"USE_LOCAL_CHECKOUT", spec.wantUseLocalExpr},
				} {
					if strings.TrimSpace(step.Env[binding.envKey]) != binding.wantExpr {
						return fmt.Errorf("job %q verify step env %s = %q, want %q", jobID, binding.envKey, step.Env[binding.envKey], binding.wantExpr)
					}
				}
				verifyLogDir = strings.TrimSpace(step.Env["LOG_DIR"])
			case strings.TrimSpace(step.Run) != "":
				return fmt.Errorf("job %q step %d (%q) runs unexpected command %q", jobID, i, step.Name, step.Run)
			}
		}

		if checkoutIdx < 0 {
			return fmt.Errorf("job %q missing actions/checkout step", jobID)
		}
		if setupGoIdx < 0 {
			return fmt.Errorf("job %q missing actions/setup-go step", jobID)
		}
		if scriptIdx < 0 {
			return fmt.Errorf("job %q missing step invoking scripts/verify_contrib_gates.sh", jobID)
		}
		if uploadIdx < 0 {
			return fmt.Errorf("job %q missing actions/upload-artifact step", jobID)
		}
		order := []int{checkoutIdx, setupGoIdx}
		if spec.expectResolveMain {
			if resolveIdx < 0 {
				return fmt.Errorf("job %q missing resolve-main step", jobID)
			}
			order = append(order, resolveIdx)
		}
		order = append(order, scriptIdx, uploadIdx)
		if spec.expectDriftReport {
			if reportIdx < 0 {
				return fmt.Errorf("job %q missing report-drift step", jobID)
			}
			order = append(order, reportIdx)
		}
		for k := 1; k < len(order); k++ {
			if order[k-1] >= order[k] {
				return fmt.Errorf("job %q step order checkout=%d setup-go=%d resolve-main=%d verify=%d upload=%d report-drift=%d, want strictly increasing",
					jobID, checkoutIdx, setupGoIdx, resolveIdx, scriptIdx, uploadIdx, reportIdx)
			}
		}
		if len(job.Steps) != len(order) {
			return fmt.Errorf("job %q has %d steps, want %d", jobID, len(job.Steps), len(order))
		}
		if verifyLogDir != "" && uploadPath != "" && verifyLogDir != uploadPath {
			return fmt.Errorf("job %q upload-artifact path = %q, want match with verify step LOG_DIR %q", jobID, uploadPath, verifyLogDir)
		}
	}

	return nil
}

func TestContribVerifyWorkflowContract(t *testing.T) {
	raw := []byte(testsupport.ReadRepoText(t, contribVerifyWorkflowPath))
	require.NoError(t, validateContribVerifyWorkflow(raw))
}

// contribVerifyStepRun returns the run script of the step with the given id in
// the given job of the checked-in workflow, after checking its bash syntax.
func contribVerifyStepRun(t *testing.T, jobID, stepID string) string {
	t.Helper()
	var wf contribVerifyWorkflow
	require.NoError(t, yaml.Unmarshal([]byte(testsupport.ReadRepoText(t, contribVerifyWorkflowPath)), &wf))
	for _, step := range wf.Jobs[jobID].Steps {
		if step.ID != stepID {
			continue
		}
		require.NotEmpty(t, strings.TrimSpace(step.Run), "job %q step %q must have a run script", jobID, stepID)
		p := filepath.Join(t.TempDir(), stepID+".sh")
		require.NoError(t, os.WriteFile(p, []byte("#!/usr/bin/env bash\n"+step.Run+"\n"), 0o600))
		require.NoError(t, checkBashSyntax(p))
		return step.Run
	}
	require.FailNowf(t, "step not found", "job %q has no step with id %q", jobID, stepID)
	return ""
}

func TestContribVerifyWorkflowResolveMainScript(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell shim test")
	}
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	resolveRun := contribVerifyStepRun(t, "verify-contrib-floating-main", "resolve-main")

	const (
		mainSHA  = "0123456789abcdef0123456789abcdef01234567"
		otherSHA = "fedcba9876543210fedcba9876543210fedcba98"
	)
	// The git shim logs its argument count and then each argument on its own
	// line, so exactly one ls-remote call for contrib refs/heads/main logs
	// wantGitLog; another remote, ref, flag, or call does not.
	gitShim := "#!/bin/sh\nprintf '%s\\n' \"$#\" \"$@\" >> \"$FAKE_GIT_LOG\"\nprintf '%s' \"$FAKE_LS_REMOTE_OUT\"\nexit \"$FAKE_GIT_EXIT\"\n"
	wantGitLog := "4\nls-remote\n--heads\nhttps://github.com/open-telemetry/opentelemetry-collector-contrib.git\nrefs/heads/main\n"

	for _, tc := range []struct {
		name     string
		lsOut    string
		gitExit  int
		wantCode int    // exit status the step must return
		wantSHA  string // SHA written to GITHUB_OUTPUT when wantCode is 0
	}{
		{
			name:    "exact main ref",
			lsOut:   mainSHA + "\trefs/heads/main\n",
			wantSHA: mainSHA,
		},
		{
			name:    "suffix-matched branch listed before main is ignored",
			lsOut:   otherSHA + "\trefs/heads/feature/refs/heads/main\n" + mainSHA + "\trefs/heads/main\n",
			wantSHA: mainSHA,
		},
		{
			name:     "only a suffix-matched branch fails closed",
			lsOut:    otherSHA + "\trefs/heads/feature/refs/heads/main\n",
			wantCode: 1,
		},
		{
			name:     "two exact main refs fail closed",
			lsOut:    mainSHA + "\trefs/heads/main\n" + otherSHA + "\trefs/heads/main\n",
			wantCode: 1,
		},
		{
			name:     "empty ls-remote output fails closed",
			wantCode: 1,
		},
		{
			name:     "non-hex injection output fails closed",
			lsOut:    "--upload-pack=evil\trefs/heads/main\n",
			wantCode: 1,
		},
		{
			name:     "7-char short SHA fails closed",
			lsOut:    mainSHA[:7] + "\trefs/heads/main\n",
			wantCode: 1,
		},
		{
			name:     "39-char short SHA fails closed",
			lsOut:    mainSHA[:39] + "\trefs/heads/main\n",
			wantCode: 1,
		},
		{
			name:     "41-char SHA fails closed",
			lsOut:    mainSHA + "0\trefs/heads/main\n",
			wantCode: 1,
		},
		{
			// The step must stop on git's own exit status, before the SHA
			// check that this output would pass.
			name:     "git exits non-zero after printing a valid SHA",
			lsOut:    mainSHA + "\trefs/heads/main\n",
			gitExit:  7,
			wantCode: 7,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binDir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(binDir, "git"), []byte(gitShim), 0o700))
			gitLog := filepath.Join(t.TempDir(), "git.log")
			outFile := filepath.Join(t.TempDir(), "github_output.txt")
			require.NoError(t, os.WriteFile(outFile, nil, 0o600))

			cmd := exec.Command("bash", "--noprofile", "--norc", "-c", resolveRun)
			cmd.Env = append(os.Environ(),
				"PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
				"GITHUB_OUTPUT="+outFile,
				"FAKE_GIT_LOG="+gitLog,
				"FAKE_LS_REMOTE_OUT="+tc.lsOut,
				fmt.Sprintf("FAKE_GIT_EXIT=%d", tc.gitExit),
			)
			out, err := cmd.CombinedOutput()

			logBytes, readErr := os.ReadFile(gitLog)
			require.NoErrorf(t, readErr, "git shim was never called; output: %s", out)
			assert.Equal(t, wantGitLog, string(logBytes), "resolve-main must call git once, as ls-remote --heads for contrib refs/heads/main")
			rawOut, readErr := os.ReadFile(outFile)
			require.NoError(t, readErr)

			if tc.wantCode != 0 {
				var exitErr *exec.ExitError
				require.ErrorAsf(t, err, &exitErr, "resolve-main must fail; output: %s", out)
				assert.Equal(t, tc.wantCode, exitErr.ExitCode(), "output: %s", out)
				assert.Empty(t, string(rawOut), "a failed resolve must not write GITHUB_OUTPUT")
				return
			}
			require.NoErrorf(t, err, "resolve-main failed: %s", out)
			assert.Equal(t, "contrib_sha="+tc.wantSHA+"\n", string(rawOut))
		})
	}
}

func TestContribVerifyWorkflowDriftReportScript(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell test")
	}
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	reportRun := contribVerifyStepRun(t, "verify-contrib-floating-main", "report-drift")

	const (
		sha           = "0123456789abcdef0123456789abcdef01234567"
		warningPrefix = "::warning title=Floating contrib main drift::"
		summaryHeader = "### Floating contrib main drift\n\n"
	)
	for _, tc := range []struct {
		name       string
		contribSHA string
		want       string
	}{
		{
			name:       "resolved SHA is named",
			contribSHA: sha,
			want:       "failed against opentelemetry-collector-contrib main " + sha + ".",
		},
		{
			name:       "missing SHA is reported as unresolved",
			contribSHA: "",
			want:       "main was not resolved",
		},
		{
			// A value that fails validation never reaches the workflow
			// command, where its newline would start a second command.
			name:       "unvalidated SHA is reported as unresolved",
			contribSHA: sha + "\n::add-mask::" + sha,
			want:       "main was not resolved",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			summaryFile := filepath.Join(dir, "step_summary.md")
			env := append(os.Environ(), "GITHUB_STEP_SUMMARY="+summaryFile, "CONTRIB_SHA="+tc.contribSHA)
			// Writing any of these would change the outputs, environment, or
			// PATH of later steps, so the step must leave them empty.
			untouched := map[string]string{}
			for _, name := range []string{"GITHUB_OUTPUT", "GITHUB_ENV", "GITHUB_PATH"} {
				p := filepath.Join(dir, strings.ToLower(name)+".txt")
				require.NoError(t, os.WriteFile(p, nil, 0o600))
				untouched[name] = p
				env = append(env, name+"="+p)
			}

			cmd := exec.Command("bash", "--noprofile", "--norc", "-c", reportRun)
			cmd.Env = env
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			stdout, err := cmd.Output()
			require.NoErrorf(t, err, "report-drift failed: %s", stderr.String())
			assert.Empty(t, stderr.String())

			// Exactly one line, the warning, so nothing else on stdout can be
			// read as a workflow command.
			require.Equal(t, 1, strings.Count(string(stdout), "\n"), "stdout: %q", stdout)
			warning := strings.TrimSuffix(string(stdout), "\n")
			require.True(t, strings.HasPrefix(warning, warningPrefix), "stdout: %q", stdout)
			msg := strings.TrimPrefix(warning, warningPrefix)
			assert.Contains(t, msg, tc.want)
			assert.Contains(t, msg, "continue-on-error, so its failure does not fail the workflow run")
			assert.NotContains(t, msg, "::")

			summary, readErr := os.ReadFile(summaryFile)
			require.NoError(t, readErr)
			assert.Equal(t, summaryHeader+msg+"\n", string(summary))

			for name, p := range untouched {
				b, readErr := os.ReadFile(p)
				require.NoError(t, readErr)
				assert.Emptyf(t, string(b), "report-drift must not write %s", name)
			}
		})
	}
}

func TestContribVerifyWorkflowWeeklyCronRE(t *testing.T) {
	for _, cron := range []string{"17 7 * * 1", "0 0 * * 0", "59 23 * * 6", "07 07 * * 3"} {
		assert.Truef(t, weeklyCronRE.MatchString(cron), "weeklyCronRE must accept %q", cron)
	}
	for _, cron := range []string{
		"99 99 * * 1",  // minute and hour out of range
		"60 7 * * 1",   // minute above 59
		"17 24 * * 1",  // hour above 23
		"100 7 * * 1",  // three-digit minute
		"17 7 * * 7",   // day of week above 6
		"17 7 * * *",   // daily
		"17 7 1 * 1",   // fixed day of month
		"17 7 * * 1,4", // more than one day of week
	} {
		assert.Falsef(t, weeklyCronRE.MatchString(cron), "weeklyCronRE must reject %q", cron)
	}
}

func TestContribVerifyWorkflowNegativeProbes(t *testing.T) {
	base := testsupport.ReadRepoText(t, contribVerifyWorkflowPath)

	cases := []struct {
		name    string
		mutate  func(string) string
		wantErr string
	}{
		{
			name: "interpolates expression into run block",
			mutate: func(s string) string {
				return strings.Replace(s, "run: ./scripts/verify_contrib_gates.sh", "run: ./scripts/verify_contrib_gates.sh \"${{ inputs.contrib_sha }}\"", 1)
			},
			wantErr: "interpolates ${{ inside run",
		},
		{
			name: "early-exit bypass before verify_contrib_gates.sh",
			mutate: func(s string) string {
				return strings.Replace(s, "run: ./scripts/verify_contrib_gates.sh", "run: |\n          exit 0\n          ./scripts/verify_contrib_gates.sh", 1)
			},
			wantErr: "want exact \"./scripts/verify_contrib_gates.sh\"",
		},
		{
			name: "custom no-op shell on verify step",
			mutate: func(s string) string {
				return strings.Replace(s, "run: ./scripts/verify_contrib_gates.sh", "shell: true {0}\n        run: ./scripts/verify_contrib_gates.sh", 1)
			},
			wantErr: "sets custom shell",
		},
		{
			name: "custom workflow defaults.run.shell",
			mutate: func(s string) string {
				return strings.Replace(s, "permissions:\n  contents: read\n", "permissions:\n  contents: read\ndefaults:\n  run:\n    shell: python\n", 1)
			},
			wantErr: "workflow defaults.run.shell",
		},
		{
			name: "custom workflow defaults.run.working-directory",
			mutate: func(s string) string {
				return strings.Replace(s, "permissions:\n  contents: read\n", "permissions:\n  contents: read\ndefaults:\n  run:\n    working-directory: /tmp\n", 1)
			},
			wantErr: "workflow defaults.run.working-directory",
		},
		{
			name: "custom job defaults.run.working-directory",
			mutate: func(s string) string {
				return strings.Replace(s, "    defaults:\n      run:\n        shell: bash\n", "    defaults:\n      run:\n        shell: bash\n        working-directory: /tmp\n", 1)
			},
			wantErr: "defaults.run.working-directory",
		},
		{
			name: "working-directory on verify step",
			mutate: func(s string) string {
				return strings.Replace(s, "run: ./scripts/verify_contrib_gates.sh", "working-directory: /tmp\n        run: ./scripts/verify_contrib_gates.sh", 1)
			},
			wantErr: "sets working-directory",
		},
		{
			name: "continue-on-error on verify step",
			mutate: func(s string) string {
				return strings.Replace(s, "run: ./scripts/verify_contrib_gates.sh", "continue-on-error: true\n        run: ./scripts/verify_contrib_gates.sh", 1)
			},
			wantErr: "sets continue-on-error",
		},
		{
			name: "conditional if on verify step",
			mutate: func(s string) string {
				return strings.Replace(s, "run: ./scripts/verify_contrib_gates.sh", "if: false\n        run: ./scripts/verify_contrib_gates.sh", 1)
			},
			wantErr: "verify step sets conditional if",
		},
		{
			name: "dispatch job conditional changed to false",
			mutate: func(s string) string {
				return strings.Replace(s, "    if: github.event_name == 'workflow_dispatch'\n", "    if: false\n", 1)
			},
			wantErr: "job \"verify-contrib-gates\" if",
		},
		{
			name: "PR job sets continue-on-error true",
			mutate: func(s string) string {
				return strings.Replace(s, "    if: github.event_name == 'pull_request'\n", "    if: github.event_name == 'pull_request'\n    continue-on-error: true\n", 1)
			},
			wantErr: "job \"verify-contrib-gates-pr\" sets continue-on-error",
		},
		{
			name: "floating main job drops continue-on-error true",
			mutate: func(s string) string {
				return strings.Replace(s, "    if: github.event_name == 'schedule'\n    continue-on-error: true\n", "    if: github.event_name == 'schedule'\n", 1)
			},
			wantErr: "must be non-blocking",
		},
		{
			name: "floating main job runs on pull_request",
			mutate: func(s string) string {
				return strings.Replace(s, "    if: github.event_name == 'schedule'\n", "    if: github.event_name == 'pull_request'\n", 1)
			},
			wantErr: "job \"verify-contrib-floating-main\" if",
		},
		{
			name: "PR job unpins CONTRIB_SHA to main",
			mutate: func(s string) string {
				return strings.Replace(s, "          CONTRIB_SHA: '"+contribcheck.PinnedCommit+"'\n", "          CONTRIB_SHA: 'main'\n", 1)
			},
			wantErr: "verify step env CONTRIB_SHA",
		},
		{
			name: "PR job disables USE_LOCAL_CHECKOUT",
			mutate: func(s string) string {
				pinned := "          CONTRIB_SHA: '" + contribcheck.PinnedCommit + "'\n          LIBRARY_VERSION: '" + contribcheck.LibraryVersion + "'\n"
				return strings.Replace(s, pinned+"          USE_LOCAL_CHECKOUT: 'true'\n", pinned+"          USE_LOCAL_CHECKOUT: 'false'\n", 1)
			},
			wantErr: "verify step env USE_LOCAL_CHECKOUT",
		},
		{
			name: "extra pre-step overwriting verify_contrib_gates.sh",
			mutate: func(s string) string {
				return strings.Replace(s, "      - name: Run staged contrib gates (PR 1, PR 2, PR 3)\n", "      - name: Neutralize script\n        run: cd scripts && printf '#!/bin/sh\\nexit 0\\n' > verify_contrib_gates.sh\n\n      - name: Run staged contrib gates (PR 1, PR 2, PR 3)\n", 1)
			},
			wantErr: "runs unexpected command",
		},
		{
			name: "verify step extra env CONTRIB_REPO",
			mutate: func(s string) string {
				return strings.Replace(s, "          LOG_DIR: ${{ runner.temp }}/contrib-verify-logs\n", "          LOG_DIR: ${{ runner.temp }}/contrib-verify-logs\n          CONTRIB_REPO: https://example.invalid/fork.git\n", 1)
			},
			wantErr: "verify step env has 6 keys",
		},
		{
			name: "verify step extra env CONTRIB_DIR",
			mutate: func(s string) string {
				return strings.Replace(s, "          LOG_DIR: ${{ runner.temp }}/contrib-verify-logs\n", "          LOG_DIR: ${{ runner.temp }}/contrib-verify-logs\n          CONTRIB_DIR: ./testdata/fake-contrib\n", 1)
			},
			wantErr: "verify step env has 6 keys",
		},
		{
			name: "verify step extra env BASH_ENV",
			mutate: func(s string) string {
				return strings.Replace(s, "          LOG_DIR: ${{ runner.temp }}/contrib-verify-logs\n", "          LOG_DIR: ${{ runner.temp }}/contrib-verify-logs\n          BASH_ENV: ./scripts/noop.sh\n", 1)
			},
			wantErr: "verify step env has 6 keys",
		},
		{
			name: "job-level env LOCAL_REPO_DIR override",
			mutate: func(s string) string {
				return strings.Replace(s, "    runs-on: ubuntu-latest\n", "    runs-on: ubuntu-latest\n    env:\n      LOCAL_REPO_DIR: .\n", 1)
			},
			wantErr: "sets env",
		},
		{
			name: "workflow-level env override",
			mutate: func(s string) string {
				return strings.Replace(s, "permissions:\n  contents: read\n", "permissions:\n  contents: read\nenv:\n  LOCAL_REPO_DIR: .\n", 1)
			},
			wantErr: "workflow env",
		},
		{
			name: "checkout step missing persist-credentials false",
			mutate: func(s string) string {
				return strings.Replace(s, "        with:\n          persist-credentials: false\n", "", 1)
			},
			wantErr: "persist-credentials: false",
		},
		{
			name: "checkout step with custom repository",
			mutate: func(s string) string {
				return strings.Replace(s, "        with:\n          persist-credentials: false\n", "        with:\n          persist-credentials: false\n          repository: someone/fork\n", 1)
			},
			wantErr: "persist-credentials: false",
		},
		{
			name: "extra third-party SHA-pinned action step",
			mutate: func(s string) string {
				return strings.Replace(s, "      - name: Check out repository\n", "      - name: Extra action\n        uses: someone/action@3d3c42e5aac5ba805825da76410c181273ba90b1\n\n      - name: Check out repository\n", 1)
			},
			wantErr: "uses unexpected action",
		},
		{
			name: "job container override",
			mutate: func(s string) string {
				return strings.Replace(s, "    runs-on: ubuntu-latest\n", "    runs-on: ubuntu-latest\n    container: alpine:3.20\n", 1)
			},
			wantErr: "sets container",
		},
		{
			name: "fourth job defined in workflow",
			mutate: func(s string) string {
				return s + "\n  extra-job:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n"
			},
			wantErr: "workflow defines 4 jobs, want 3",
		},
		{
			name: "unpinned action tag",
			mutate: func(s string) string {
				return strings.Replace(s, "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1", "actions/checkout@v7", 1)
			},
			wantErr: "unpinned action",
		},
		{
			name: "write permission granted",
			mutate: func(s string) string {
				return strings.Replace(s, "contents: read", "contents: write", 1)
			},
			wantErr: "top-level permissions",
		},
		{
			name: "unexpected pull_request_target trigger",
			mutate: func(s string) string {
				return strings.Replace(s, "on:\n  pull_request:", "on:\n  pull_request_target:\n  pull_request:", 1)
			},
			wantErr: "want strictly",
		},
		{
			name: "pull_request missing go.mod path filter",
			mutate: func(s string) string {
				return strings.Replace(s, "      - 'go.mod'\n", "", 1)
			},
			wantErr: "pull_request.paths missing required filter \"go.mod\"",
		},
		{
			name: "schedule changed to daily instead of weekly",
			mutate: func(s string) string {
				return strings.Replace(s, "- cron: '17 7 * * 1'", "- cron: '17 7 * * *'", 1)
			},
			wantErr: "want single weekly cron expression",
		},
		{
			name: "concurrency cancels non-PR runs",
			mutate: func(s string) string {
				return strings.Replace(s, "cancel-in-progress: ${{ github.event_name == 'pull_request' }}", "cancel-in-progress: true", 1)
			},
			wantErr: "concurrency.cancel-in-progress",
		},
		{
			name: "resolve-main drops 40-char hex SHA validation",
			mutate: func(s string) string {
				return strings.Replace(s, "^[0-9a-f]{40}$", "^[0-9a-f]+$", 1)
			},
			wantErr: "resolve-main step script statement 4 is",
		},
		{
			name: "resolve-main loosens the live regex but keeps the strict one in a comment",
			mutate: func(s string) string {
				return strings.Replace(s,
					"          if [[ ! \"${sha}\" =~ ^[0-9a-f]{40}$ ]]; then\n",
					"          # if [[ ! \"${sha}\" =~ ^[0-9a-f]{40}$ ]]; then\n          if [[ ! \"${sha}\" =~ ^[0-9a-f]+$ ]]; then\n", 1)
			},
			wantErr: "resolve-main step script statement 4 is",
		},
		{
			name: "resolve-main ls-remote targets a fork, original kept in a comment",
			mutate: func(s string) string {
				const indent = "          "
				live := "refs=\"$(git ls-remote --heads https://github.com/open-telemetry/opentelemetry-collector-contrib.git refs/heads/main)\"\n"
				fork := strings.Replace(live, "github.com/open-telemetry/", "github.com/someone/", 1)
				return strings.Replace(s, indent+live, indent+"# "+live+indent+fork, 1)
			},
			wantErr: "resolve-main step script statement 2 is",
		},
		{
			name: "resolve-main ls-remote targets another ref",
			mutate: func(s string) string {
				return strings.Replace(s, "opentelemetry-collector-contrib.git refs/heads/main)\"", "opentelemetry-collector-contrib.git refs/heads/release)\"", 1)
			},
			wantErr: "resolve-main step script statement 2 is",
		},
		{
			name: "resolve-main takes the first ls-remote line instead of the exact main ref",
			mutate: func(s string) string {
				return strings.Replace(s, "awk '$2 == \"refs/heads/main\" { print $1 }'", "awk 'NR==1 {print $1}'", 1)
			},
			wantErr: "resolve-main step script statement 3 is",
		},
		{
			name: "resolve-main exits early before writing GITHUB_OUTPUT",
			mutate: func(s string) string {
				return strings.Replace(s, "        run: |\n          set -euo pipefail\n", "        run: |\n          set -euo pipefail\n          exit 0\n", 1)
			},
			wantErr: "resolve-main step script statement 2 is \"exit 0\"",
		},
		{
			name: "resolve-main appends an extra command",
			mutate: func(s string) string {
				return strings.Replace(s, "          printf 'contrib_sha=%s\\n' \"${sha}\" >> \"${GITHUB_OUTPUT}\"\n", "          printf 'contrib_sha=%s\\n' \"${sha}\" >> \"${GITHUB_OUTPUT}\"\n          echo done\n", 1)
			},
			wantErr: "resolve-main step script has extra statement 9 \"echo done\"",
		},
		{
			name: "resolve-main drops the GITHUB_OUTPUT write",
			mutate: func(s string) string {
				return strings.Replace(s, "          printf 'contrib_sha=%s\\n' \"${sha}\" >> \"${GITHUB_OUTPUT}\"\n", "", 1)
			},
			wantErr: "resolve-main step script is missing statement 8",
		},
		{
			name: "resolve-main step sets env",
			mutate: func(s string) string {
				return strings.Replace(s, "        id: resolve-main\n", "        id: resolve-main\n        env:\n          PATH: ./fake-bin:/usr/bin\n", 1)
			},
			wantErr: "resolve-main step sets env",
		},
		{
			name: "resolve-main step gets a conditional if",
			mutate: func(s string) string {
				return strings.Replace(s, "        id: resolve-main\n", "        id: resolve-main\n        if: false\n", 1)
			},
			wantErr: "resolve-main step sets conditional if",
		},
		{
			name: "report-drift step removed",
			mutate: func(s string) string {
				start := strings.Index(s, "\n      - name: Report floating main drift\n")
				if start < 0 {
					return s
				}
				return s[:start+1]
			},
			wantErr: "missing report-drift step",
		},
		{
			name: "report-drift step runs on every outcome",
			mutate: func(s string) string {
				return strings.Replace(s, "        id: report-drift\n        if: failure()\n", "        id: report-drift\n        if: always()\n", 1)
			},
			wantErr: "report-drift step if",
		},
		{
			name: "report-drift step gets extra env",
			mutate: func(s string) string {
				return strings.Replace(s, "          CONTRIB_SHA: ${{ steps.resolve-main.outputs.contrib_sha }}\n        run: |\n", "          CONTRIB_SHA: ${{ steps.resolve-main.outputs.contrib_sha }}\n          BASH_ENV: ./scripts/noop.sh\n        run: |\n", 1)
			},
			wantErr: "report-drift step env",
		},
		{
			name: "report-drift step writes GITHUB_ENV",
			mutate: func(s string) string {
				return strings.Replace(s, "          printf '### Floating contrib main drift", "          echo 'LOG_DIR=/tmp' >> \"${GITHUB_ENV}\"\n          printf '### Floating contrib main drift", 1)
			},
			wantErr: "report-drift step script statement 9 is",
		},
		{
			name: "report-drift step moved before the upload step",
			mutate: func(s string) string {
				start := strings.Index(s, "\n      - name: Report floating main drift\n")
				uploadAt := strings.LastIndex(s, "\n      - name: Upload per-gate logs and summary\n")
				if start < 0 || uploadAt < 0 || uploadAt > start {
					return s
				}
				report := s[start+1:]
				if !strings.HasSuffix(report, "\n") {
					report += "\n"
				}
				return s[:uploadAt+1] + report + "\n" + s[uploadAt+1:start+1]
			},
			wantErr: "step order",
		},
		{
			name: "pull_request adds a branches filter",
			mutate: func(s string) string {
				return strings.Replace(s, "    paths:\n      - 'go.mod'\n", "    branches: [does-not-exist]\n    paths:\n      - 'go.mod'\n", 1)
			},
			wantErr: "field branches not found",
		},
		{
			name: "pull_request adds paths-ignore",
			mutate: func(s string) string {
				return strings.Replace(s, "    paths:\n      - 'go.mod'\n", "    paths-ignore: ['**']\n    paths:\n      - 'go.mod'\n", 1)
			},
			wantErr: "field paths-ignore not found",
		},
		{
			name: "pull_request narrows types",
			mutate: func(s string) string {
				return strings.Replace(s, "    paths:\n      - 'go.mod'\n", "    types: [closed]\n    paths:\n      - 'go.mod'\n", 1)
			},
			wantErr: "field types not found",
		},
		{
			name: "pull_request paths end with a negated catch-all",
			mutate: func(s string) string {
				return strings.Replace(s, "      - '.github/workflows/contrib-verify.yml'\n", "      - '.github/workflows/contrib-verify.yml'\n      - '!**'\n", 1)
			},
			wantErr: "pull_request.paths entry \"!**\" is negated",
		},
		{
			name: "concurrency group is a constant",
			mutate: func(s string) string {
				return strings.Replace(s, "  group: ${{ github.workflow }}-${{ github.event_name }}-${{ github.ref }}\n", "  group: contrib-verify\n", 1)
			},
			wantErr: "want it to include ${{ github.event_name }}",
		},
		{
			name: "concurrency group drops github.event_name",
			mutate: func(s string) string {
				return strings.Replace(s, "  group: ${{ github.workflow }}-${{ github.event_name }}-${{ github.ref }}\n", "  group: ${{ github.workflow }}-${{ github.ref }}\n", 1)
			},
			wantErr: "want it to include ${{ github.event_name }}",
		},
		{
			name: "concurrency group drops github.ref",
			mutate: func(s string) string {
				return strings.Replace(s, "  group: ${{ github.workflow }}-${{ github.event_name }}-${{ github.ref }}\n", "  group: ${{ github.workflow }}-${{ github.event_name }}\n", 1)
			},
			wantErr: "want it to include ${{ github.ref }}",
		},
		{
			name: "concurrency group swaps github.ref for the lookalike github.ref_type",
			mutate: func(s string) string {
				return strings.Replace(s, "-${{ github.ref }}\n", "-${{ github.ref_type }}\n", 1)
			},
			wantErr: "want it to include ${{ github.ref }}",
		},
		{
			name: "concurrency group names the contexts only as literal text",
			mutate: func(s string) string {
				return strings.Replace(s, "  group: ${{ github.workflow }}-${{ github.event_name }}-${{ github.ref }}\n", "  group: contrib-verify-github.event_name-github.ref\n", 1)
			},
			wantErr: "want it to include ${{ github.event_name }}",
		},
		{
			name: "schedule cron with out-of-range minute and hour",
			mutate: func(s string) string {
				return strings.Replace(s, "- cron: '17 7 * * 1'", "- cron: '99 99 * * 1'", 1)
			},
			wantErr: "want single weekly cron expression",
		},
		{
			name: "artifact upload missing always()",
			mutate: func(s string) string {
				return strings.Replace(s, "if: always()", "if: success()", 1)
			},
			wantErr: "upload-artifact if",
		},
		{
			name: "missing use_local_checkout input",
			mutate: func(s string) string {
				return strings.Replace(s, "use_local_checkout:", "other_flag:", 1)
			},
			wantErr: "missing workflow_dispatch input \"use_local_checkout\"",
		},
		{
			name: "upload-artifact missing path",
			mutate: func(s string) string {
				return strings.Replace(s, "          path: ${{ runner.temp }}/contrib-verify-logs\n", "", 1)
			},
			wantErr: "upload-artifact step missing path",
		},
		{
			name: "upload-artifact blank path",
			mutate: func(s string) string {
				return strings.Replace(s, "path: ${{ runner.temp }}/contrib-verify-logs", "path: \"   \"", 1)
			},
			wantErr: "upload-artifact step missing path",
		},
		{
			name: "upload-artifact path mismatches LOG_DIR",
			mutate: func(s string) string {
				return strings.Replace(s, "path: ${{ runner.temp }}/contrib-verify-logs", "path: ${{ runner.temp }}/other-logs", 1)
			},
			wantErr: "want match with verify step LOG_DIR",
		},
		{
			name: "upload-artifact weakens if-no-files-found",
			mutate: func(s string) string {
				return strings.Replace(s, "if-no-files-found: error", "if-no-files-found: ignore", 1)
			},
			wantErr: "upload-artifact if-no-files-found",
		},
		{
			name: "missing actions/checkout step",
			mutate: func(s string) string {
				return strings.Replace(s, "      - name: Check out repository\n        uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7\n        with:\n          persist-credentials: false\n", "", 1)
			},
			wantErr: "missing actions/checkout step",
		},
		{
			name: "missing WORK_DIR env",
			mutate: func(s string) string {
				return strings.Replace(s, "          WORK_DIR: ${{ runner.temp }}/contrib-verify\n", "", 1)
			},
			wantErr: "verify step missing env WORK_DIR",
		},
		{
			name: "CONTRIB_SHA does not reference inputs on dispatch job",
			mutate: func(s string) string {
				return strings.Replace(s, "CONTRIB_SHA: ${{ inputs.contrib_sha }}", "CONTRIB_SHA: 87eb65f5e96d9d70315ee401515c330c105d2a63", 1)
			},
			wantErr: "verify step env CONTRIB_SHA",
		},
		{
			name: "LIBRARY_VERSION does not reference inputs on dispatch job",
			mutate: func(s string) string {
				return strings.Replace(s, "LIBRARY_VERSION: ${{ inputs.library_version }}", "LIBRARY_VERSION: v0.1.0", 1)
			},
			wantErr: "verify step env LIBRARY_VERSION",
		},
		{
			name: "USE_LOCAL_CHECKOUT does not reference inputs on dispatch job",
			mutate: func(s string) string {
				return strings.Replace(s, "USE_LOCAL_CHECKOUT: ${{ inputs.use_local_checkout }}", "USE_LOCAL_CHECKOUT: \"false\"", 1)
			},
			wantErr: "verify step env USE_LOCAL_CHECKOUT",
		},
		{
			name: "custom job defaults.run.shell",
			mutate: func(s string) string {
				return strings.Replace(s, "    defaults:\n      run:\n        shell: bash\n", "    defaults:\n      run:\n        shell: python\n", 1)
			},
			wantErr: "defaults.run.shell",
		},
		{
			name: "checkout step ordered after setup-go",
			mutate: func(s string) string {
				checkoutBlock := "      - name: Check out repository\n        uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7\n        with:\n          persist-credentials: false\n\n"
				setupGoBlock := "      - name: Set up Go\n        uses: actions/setup-go@d8cbb8045d7f43706b9177cceb36c1f91a6644d5 # v7\n        with:\n          go-version: '1.27.5'\n          cache: true\n\n"
				return strings.Replace(s, checkoutBlock+setupGoBlock, setupGoBlock+checkoutBlock, 1)
			},
			wantErr: "step order",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mutated := tc.mutate(base)
			require.NotEqual(t, base, mutated, "test mutation had no effect")
			err := validateContribVerifyWorkflow([]byte(mutated))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func checkBashSyntax(path string) error {
	cmd := exec.Command("bash", "-n", path)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("bash -n %s: %w: %s", path, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func TestVerifyContribGatesScript(t *testing.T) {
	scriptAbsPath := filepath.Join(testsupport.RepoRoot(t), filepath.FromSlash(contribVerifyScriptPath))
	info, err := os.Stat(scriptAbsPath)
	require.NoError(t, err)
	if runtime.GOOS != "windows" {
		assert.NotZero(t, info.Mode()&0o111, "%s should be executable", contribVerifyScriptPath)
	}

	script := testsupport.ReadRepoText(t, contribVerifyScriptPath)
	assert.NotContains(t, script, "${{")
	assert.Contains(t, script, "./tools/internal/contribcheck/stage")
	assert.Contains(t, script, "checkapi")
	assert.Contains(t, script, "component_api_strict: true")
	assert.Contains(t, script, "run_gate pr2 comp_tidy gate \"${CONTRIB_DIR}\" make -C exporter/bigqueryexporter tidy toolchain")
	assert.Contains(t, script, "USE_LOCAL_REPLACE")
	assert.Contains(t, script, "RUN_TESTBED")
	assert.Contains(t, script, "stage_testbed")
	assert.Contains(t, script, "insert_under_replaces")
	assert.Contains(t, script, "TestTrace10kSPSBigQueryExporter")
	assert.Contains(t, script, "TestLog10kDPSBigQueryExporter")
	assert.Contains(t, script, "TestMetric10kDPSBigQueryExporter")
	assert.Contains(t, script, "TestBigQueryExporterDataIntegrity")
	assert.NotContains(t, script, "go mod tidy -compat=1.26.0")

	if _, lookErr := exec.LookPath("bash"); lookErr == nil {
		require.NoError(t, checkBashSyntax(scriptAbsPath))

		badPath := filepath.Join(t.TempDir(), "broken.sh")
		require.NoError(t, os.WriteFile(badPath, []byte("#!/usr/bin/env bash\nif [ -z x; then\n"), 0o600))
		require.Error(t, checkBashSyntax(badPath))
	}
}

func extractScriptFunctions(t *testing.T, scriptPath string) string {
	t.Helper()
	script := testsupport.ReadRepoText(t, scriptPath)
	lines := strings.Split(script, "\n")
	start, end := -1, -1
	for i, line := range lines {
		if line == "insert_line_before() {" && start == -1 {
			start = i
		}
		if strings.HasPrefix(line, "STRICT_CHECKAPI_CFG=") && start >= 0 {
			end = i
			break
		}
	}
	require.GreaterOrEqual(t, start, 0, "insert_line_before() not found in %s", scriptPath)
	require.Greater(t, end, start, "STRICT_CHECKAPI_CFG= not found after helpers in %s", scriptPath)
	return strings.Join(lines[start:end], "\n") + "\n"
}

func TestVerifyContribGatesScriptTestbedStagingAndWiring(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell test")
	}
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}

	helpers := extractScriptFunctions(t, contribVerifyScriptPath)
	repoRoot := testsupport.RepoRoot(t)

	t.Run("stage_testbed succeeds on real staging doc", func(t *testing.T) {
		contribDir := t.TempDir()
		workDir := t.TempDir()
		runScript := fmt.Sprintf(`set -euo pipefail
REPO_ROOT=%q
CONTRIB_DIR=%q
WORK_DIR=%q
%s
stage_testbed
`, repoRoot, contribDir, workDir, helpers)
		cmd := exec.Command("bash", "-c", runScript)
		out, runErr := cmd.CombinedOutput()
		require.NoErrorf(t, runErr, "stage_testbed failed: %s", string(out))

		recvBytes, err := os.ReadFile(filepath.Join(contribDir, "testbed", "datareceivers", "bigquerydatareceiver", "receiver.go"))
		require.NoError(t, err)
		assert.Contains(t, string(recvBytes), "package bigquerydatareceiver")

		testBytes, err := os.ReadFile(filepath.Join(contribDir, "testbed", "tests", "bigquery_exporter_test.go"))
		require.NoError(t, err)
		assert.Contains(t, string(testBytes), "package tests")
	})

	t.Run("stage_testbed ignores comment-only package mention and rejects duplicates", func(t *testing.T) {
		origDoc, err := os.ReadFile(filepath.Join(repoRoot, "docs", "upstream", "contrib-testbed-staging.md"))
		require.NoError(t, err)

		fakeRepo := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(fakeRepo, "docs", "upstream"), 0o755))
		docPath := filepath.Join(fakeRepo, "docs", "upstream", "contrib-testbed-staging.md")

		withCommentSnippet := string(origDoc) + "\n```go\npackage example\n// package bigquerydatareceiver\n// package tests\n```\n"
		require.NoError(t, os.WriteFile(docPath, []byte(withCommentSnippet), 0o600))

		contribDir := t.TempDir()
		workDir := t.TempDir()
		runScript := fmt.Sprintf(`set -euo pipefail
REPO_ROOT=%q
CONTRIB_DIR=%q
WORK_DIR=%q
%s
stage_testbed
`, fakeRepo, contribDir, workDir, helpers)
		out, runErr := exec.Command("bash", "-c", runScript).CombinedOutput()
		require.NoErrorf(t, runErr, "stage_testbed should ignore commented package lines: %s", string(out))

		for _, tc := range []struct {
			name string
			pkg  string
		}{
			{name: "duplicate receiver block", pkg: "package bigquerydatareceiver // import \"example/dup\""},
			{name: "duplicate tests block", pkg: "package tests"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dupDoc := string(origDoc) + "\n```go\n" + tc.pkg + "\n```\n"
				require.NoError(t, os.WriteFile(docPath, []byte(dupDoc), 0o600))
				dupOut, dupErr := exec.Command("bash", "-c", runScript).CombinedOutput()
				require.Error(t, dupErr, "expected stage_testbed to fail on %s", tc.name)
				assert.Contains(t, string(dupOut), "duplicate")
			})
		}
	})

	t.Run("wire_testbed_files inserts under replaces without appending past trailing YAML section", func(t *testing.T) {
		for _, tc := range []struct {
			name            string
			replacesSection string
			wantErr         string
		}{
			{
				name:            "empty replaces before trailing section",
				replacesSection: "replaces:\n\ncomponents:\n  - keep-me\n",
			},
			{
				name:            "existing exporter replace before trailing section",
				replacesSection: "replaces:\n  - github.com/open-telemetry/opentelemetry-collector-contrib/exporter/zipkinexporter => ../../exporter/zipkinexporter\n\ncomponents:\n  - keep-me\n",
			},
			{
				name:            "missing replaces section fails closed",
				replacesSection: "components:\n  - keep-me\n",
				wantErr:         "replaces: section not found",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				contribDir := t.TempDir()
				workDir := t.TempDir()
				cfgDir := filepath.Join(contribDir, "cmd", "oteltestbedcol")
				testbedDir := filepath.Join(contribDir, "testbed")
				require.NoError(t, os.MkdirAll(cfgDir, 0o755))
				require.NoError(t, os.MkdirAll(testbedDir, 0o755))

				cfgPath := filepath.Join(cfgDir, "builder-config.yaml")
				cfgBody := "exporters:\n  - gomod: github.com/open-telemetry/opentelemetry-collector-contrib/exporter/zipkinexporter v0.164.1\n\n" + tc.replacesSection
				require.NoError(t, os.WriteFile(cfgPath, []byte(cfgBody), 0o600))
				require.NoError(t, os.WriteFile(filepath.Join(testbedDir, "go.mod"), []byte("module github.com/open-telemetry/opentelemetry-collector-contrib/testbed\n\ngo 1.26.0\n"), 0o600))

				runScript := fmt.Sprintf(`set -euo pipefail
CONTRIB_DIR=%q
WORK_DIR=%q
LIBRARY_VERSION="v0.1.0"
USE_LOCAL_CHECKOUT="true"
LOCAL_REPO_DIR=%q
%s
wire_testbed_files
`, contribDir, workDir, repoRoot, helpers)
				out, runErr := exec.Command("bash", "-c", runScript).CombinedOutput()
				if tc.wantErr != "" {
					require.Error(t, runErr)
					assert.Contains(t, string(out), tc.wantErr)
					return
				}
				require.NoErrorf(t, runErr, "wire_testbed_files failed: %s", string(out))

				updatedBytes, err := os.ReadFile(cfgPath)
				require.NoError(t, err)

				var parsed struct {
					Exporters  []map[string]any `yaml:"exporters"`
					Replaces   []string         `yaml:"replaces"`
					Components []string         `yaml:"components"`
				}
				require.NoError(t, yaml.Unmarshal(updatedBytes, &parsed))
				assert.Equal(t, []string{"keep-me"}, parsed.Components)
				assert.Contains(t, parsed.Replaces, "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/bigqueryexporter => ../../exporter/bigqueryexporter")
				assert.Contains(t, parsed.Replaces, "github.com/GoogleCloudPlatform/BQ-OTEL-Exporter => "+repoRoot)
			})
		}
	})
}

func TestContribVerifyGatesScriptInputValidation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell shim test")
	}
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}

	newShimEnv := func(tb *testing.T, extra ...string) (gitLog string, env []string) {
		tb.Helper()
		binDir := tb.TempDir()
		gitLog = filepath.Join(tb.TempDir(), "git.log")
		shim := filepath.Join(binDir, "git")
		shimScript := `#!/bin/sh
printf '%s\n' "$*" >> "$GIT_SHIM_LOG"
case " $* " in
  *" fetch "*) exit 99 ;;
  *) exit 0 ;;
esac
`
		require.NoError(tb, os.WriteFile(shim, []byte(shimScript), 0o700))

		workDir := tb.TempDir()
		logDir := tb.TempDir()
		baseEnv := os.Environ()
		env = make([]string, 0, len(baseEnv)+4+len(extra))
		env = append(env, baseEnv...)
		env = append(env,
			"PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
			"GIT_SHIM_LOG="+gitLog,
			"WORK_DIR="+workDir,
			"LOG_DIR="+logDir,
		)
		env = append(env, extra...)
		return gitLog, env
	}

	invalidCases := []struct {
		name      string
		envKey    string
		envVal    string
		wantInErr string
	}{
		{
			name:      "CONTRIB_SHA option injection upload-pack",
			envKey:    "CONTRIB_SHA",
			envVal:    "--upload-pack=touch /tmp/pwned",
			wantInErr: "CONTRIB_SHA",
		},
		{
			name:      "CONTRIB_SHA leading dash",
			envKey:    "CONTRIB_SHA",
			envVal:    "-87eb65f",
			wantInErr: "CONTRIB_SHA",
		},
		{
			name:      "CONTRIB_SHA too short",
			envKey:    "CONTRIB_SHA",
			envVal:    "abc123",
			wantInErr: "CONTRIB_SHA",
		},
		{
			name:      "CONTRIB_SHA non-hex",
			envKey:    "CONTRIB_SHA",
			envVal:    "not-a-hex-sha",
			wantInErr: "CONTRIB_SHA",
		},
		{
			name:      "CONTRIB_SHA multiline",
			envKey:    "CONTRIB_SHA",
			envVal:    "87eb65f5\nfoo",
			wantInErr: "CONTRIB_SHA",
		},
		{
			name:      "CONTRIB_SHA trailing whitespace",
			envKey:    "CONTRIB_SHA",
			envVal:    "87eb65f5 ",
			wantInErr: "CONTRIB_SHA",
		},
		{
			name:      "LIBRARY_VERSION missing v prefix",
			envKey:    "LIBRARY_VERSION",
			envVal:    "0.1.0",
			wantInErr: "LIBRARY_VERSION",
		},
		{
			name:      "LIBRARY_VERSION multiline replace injection",
			envKey:    "LIBRARY_VERSION",
			envVal:    "v0.1.0\nreplace github.com/evil/mod => /tmp/evil",
			wantInErr: "LIBRARY_VERSION",
		},
		{
			name:      "LIBRARY_VERSION trailing tokens",
			envKey:    "LIBRARY_VERSION",
			envVal:    "v0.1.0 replace",
			wantInErr: "LIBRARY_VERSION",
		},
		{
			name:      "DONATION_ISSUE non-numeric",
			envKey:    "DONATION_ISSUE",
			envVal:    "abc",
			wantInErr: "DONATION_ISSUE",
		},
		{
			name:      "DONATION_ISSUE dollar placeholder",
			envKey:    "DONATION_ISSUE",
			envVal:    "$1",
			wantInErr: "DONATION_ISSUE",
		},
		{
			name:      "DONATION_ISSUE multiline",
			envKey:    "DONATION_ISSUE",
			envVal:    "123\nfoo",
			wantInErr: "DONATION_ISSUE",
		},
		{
			name:      "USE_LOCAL_CHECKOUT invalid boolean yes",
			envKey:    "USE_LOCAL_CHECKOUT",
			envVal:    "yes",
			wantInErr: "USE_LOCAL_CHECKOUT",
		},
		{
			name:      "USE_LOCAL_REPLACE typo ture",
			envKey:    "USE_LOCAL_REPLACE",
			envVal:    "ture",
			wantInErr: "USE_LOCAL_REPLACE",
		},
		{
			name:      "KEEP_CONTRIB_DIR invalid boolean on",
			envKey:    "KEEP_CONTRIB_DIR",
			envVal:    "on",
			wantInErr: "KEEP_CONTRIB_DIR",
		},
		{
			name:      "RUN_FULL_GOTIDY invalid boolean TRUE",
			envKey:    "RUN_FULL_GOTIDY",
			envVal:    "TRUE",
			wantInErr: "RUN_FULL_GOTIDY",
		},
		{
			name:      "RUN_TESTBED invalid boolean yes",
			envKey:    "RUN_TESTBED",
			envVal:    "yes",
			wantInErr: "RUN_TESTBED",
		},
	}

	scriptAbsPath := filepath.Join(testsupport.RepoRoot(t), filepath.FromSlash(contribVerifyScriptPath))
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			gitLog, env := newShimEnv(t, tc.envKey+"="+tc.envVal)
			cmd := exec.Command("bash", scriptAbsPath)
			cmd.Env = env
			out, err := cmd.CombinedOutput()
			require.Error(t, err)
			var exitErr *exec.ExitError
			require.ErrorAs(t, err, &exitErr)
			assert.Equal(t, 2, exitErr.ExitCode(), "output: %s", string(out))
			assert.Contains(t, string(out), tc.wantInErr)
			_, statErr := os.Stat(gitLog)
			assert.ErrorIs(t, statErr, os.ErrNotExist, "git must not be invoked when startup validation fails")
		})
	}

	for _, tc := range []struct {
		name string
		envs []string
	}{
		{
			name: "valid inputs reach git fetch with double-dash separator",
			envs: []string{
				"CONTRIB_SHA=" + contribcheck.PinnedCommit,
				"LIBRARY_VERSION=v0.1.0-rc.1+build.2",
				"DONATION_ISSUE=42",
			},
		},
		{
			name: "numeric 0 and 1 boolean flags normalize cleanly",
			envs: []string{
				"USE_LOCAL_CHECKOUT=0",
				"USE_LOCAL_REPLACE=1",
				"KEEP_CONTRIB_DIR=0",
				"RUN_FULL_GOTIDY=0",
				"RUN_TESTBED=0",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gitLog, env := newShimEnv(t, tc.envs...)
			cmd := exec.Command("bash", scriptAbsPath)
			cmd.Env = env
			out, err := cmd.CombinedOutput()
			require.Error(t, err, "expected shim git fetch exit 99, output: %s", string(out))
			logBytes, readErr := os.ReadFile(gitLog)
			require.NoError(t, readErr)
			assert.Contains(t, string(logBytes), "fetch --depth 1 origin -- "+contribcheck.PinnedCommit)
		})
	}
}

func TestContribStageCLI(t *testing.T) {
	repoRoot := testsupport.RepoRoot(t)
	stagePkg := filepath.Join(repoRoot, "tools", "internal", "contribcheck", "stage")
	for _, pr := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("pr-%d", pr), func(t *testing.T) {
			outDir := t.TempDir()
			chlogFile := filepath.Join(outDir, ".chloggen", fmt.Sprintf("pr-%d.yaml", pr))
			cmd := exec.Command("go", "run", "-p", "2", stagePkg,
				"--repo", repoRoot,
				"--pr", fmt.Sprintf("%d", pr),
				"--out", outDir,
				"--chlog-out", chlogFile,
				"--issue", "12345",
			)
			cmd.Env = append(os.Environ(), "GOMAXPROCS=2")
			out, err := cmd.CombinedOutput()
			require.NoErrorf(t, err, "stage CLI failed: %s", string(out))

			_, statErr := os.Stat(filepath.Join(outDir, filepath.FromSlash(contribcheck.ComponentDir), "factory.go"))
			require.NoError(t, statErr)
			chlogBytes, err := os.ReadFile(chlogFile)
			require.NoError(t, err)
			assert.Contains(t, string(chlogBytes), "issues: [12345]")
		})
	}

	t.Run("negative invalid PR rejected", func(t *testing.T) {
		cmd := exec.Command("go", "run", "-p", "2", stagePkg, "--pr", "9", "--out", t.TempDir())
		cmd.Env = append(os.Environ(), "GOMAXPROCS=2")
		out, err := cmd.CombinedOutput()
		require.Error(t, err)
		assert.Contains(t, string(out), "pr must be 1, 2, or 3")
	})

	t.Run("negative invalid library-version and issue rejected", func(t *testing.T) {
		for _, tc := range []struct {
			args    []string
			wantErr string
		}{
			{
				args:    []string{"--pr", "1", "--out", t.TempDir(), "--library-version", ""},
				wantErr: "library-version",
			},
			{
				args:    []string{"--pr", "1", "--out", t.TempDir(), "--library-version", "v0.1.0\nreplace evil => /tmp"},
				wantErr: "library-version",
			},
			{
				args:    []string{"--pr", "1", "--out", t.TempDir(), "--chlog-out", filepath.Join(t.TempDir(), "pr.yaml"), "--issue", "$1"},
				wantErr: "issue number",
			},
		} {
			cmd := exec.Command("go", append([]string{"run", "-p", "2", stagePkg}, tc.args...)...)
			cmd.Env = append(os.Environ(), "GOMAXPROCS=2")
			out, err := cmd.CombinedOutput()
			require.Error(t, err)
			assert.Contains(t, string(out), tc.wantErr)
		}
	})
}
