// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestProbe(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(healthy.Close)

	if err := probe(context.Background(), healthy.URL, time.Second); err != nil {
		t.Fatalf("probe(healthy) = %v, want nil", err)
	}

	unhealthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(unhealthy.Close)

	if err := probe(context.Background(), unhealthy.URL, time.Second); err == nil {
		t.Fatal("probe(unhealthy) = nil, want non-nil error")
	}

	redirectTargetHits := 0
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirectTargetHits++
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(redirectTarget.Close)

	redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, redirectTarget.URL, http.StatusFound)
	}))
	t.Cleanup(redirecting.Close)

	if err := probe(context.Background(), redirecting.URL, time.Second); err == nil {
		t.Fatal("probe(redirecting) = nil, want non-nil error refusing redirects")
	}
	if redirectTargetHits != 0 {
		t.Fatalf("redirect target received %d hits, want 0", redirectTargetHits)
	}

	for _, bad := range []string{"file:///etc/passwd", "ftp://127.0.0.1:13133/", "http://", "--help"} {
		if err := probe(context.Background(), bad, time.Second); err == nil {
			t.Errorf("probe(%q) = nil, want URL validation error", bad)
		}
	}

	err := probe(context.Background(), "http://secretuser:secretpass@127.0.0.1:1/", 100*time.Millisecond)
	if err == nil {
		t.Fatal("probe(unreachable) = nil, want error")
	}
	if strings.Contains(err.Error(), "secretpass") {
		t.Errorf("probe error leaked password: %q", err.Error())
	}
}

func mapGetenv(env map[string]string) func(string) string {
	return func(k string) string {
		return env[k]
	}
}

func writeServerCertPEM(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	cert := srv.Certificate()
	pemBytes := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: cert.Raw,
	})
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
		t.Fatalf("WriteFile(ca.pem): %v", err)
	}
	return path
}

func TestParseConfigFlagsEnvAndPositionalCompatibility(t *testing.T) {
	t.Run("zero_args_uses_defaults", func(t *testing.T) {
		var stderr bytes.Buffer
		opts, err := parseConfig(nil, mapGetenv(nil), &stderr)
		if err != nil {
			t.Fatalf("parseConfig(nil) error = %v", err)
		}
		if opts.target != defaultTargetURL || opts.timeout != defaultProbeTimeout || opts.caFile != "" || opts.insecure {
			t.Fatalf("parseConfig(nil) = %+v, want default options", opts)
		}
	})

	t.Run("bare_positional_url_compatible", func(t *testing.T) {
		var stderr bytes.Buffer
		opts, err := parseConfig([]string{"http://127.0.0.1:13133/healthz"}, mapGetenv(nil), &stderr)
		if err != nil {
			t.Fatalf("parseConfig(positional) error = %v", err)
		}
		if opts.target != "http://127.0.0.1:13133/healthz" || opts.timeout != defaultProbeTimeout {
			t.Fatalf("parseConfig(positional) = %+v", opts)
		}
	})

	t.Run("empty_positional_url_keeps_default", func(t *testing.T) {
		var stderr bytes.Buffer
		opts, err := parseConfig([]string{""}, mapGetenv(nil), &stderr)
		if err != nil {
			t.Fatalf("parseConfig(empty) error = %v", err)
		}
		if opts.target != defaultTargetURL {
			t.Fatalf("target = %q, want %q", opts.target, defaultTargetURL)
		}
	})

	t.Run("env_fallbacks_applied", func(t *testing.T) {
		var stderr bytes.Buffer
		env := map[string]string{
			envTimeout:  "5s",
			envCAFile:   "/etc/certs/ca.pem",
			envInsecure: "true",
		}
		opts, err := parseConfig([]string{"https://127.0.0.1:13133/"}, mapGetenv(env), &stderr)
		if err != nil {
			t.Fatalf("parseConfig(env) error = %v", err)
		}
		if opts.timeout != 5*time.Second || opts.caFile != "/etc/certs/ca.pem" || !opts.insecure {
			t.Fatalf("parseConfig(env) = %+v, want timeout=5s caFile=/etc/certs/ca.pem insecure=true", opts)
		}
	})

	t.Run("explicit_cli_flags_override_env", func(t *testing.T) {
		var stderr bytes.Buffer
		env := map[string]string{
			envTimeout:  "not-a-duration",
			envCAFile:   "/env/ca.pem",
			envInsecure: "not-a-bool",
		}
		args := []string{"--timeout=1500ms", "--ca-file=/flag/ca.pem", "--insecure=false", "https://127.0.0.1:13133/"}
		opts, err := parseConfig(args, mapGetenv(env), &stderr)
		if err != nil {
			t.Fatalf("parseConfig(override) error = %v", err)
		}
		if opts.timeout != 1500*time.Millisecond || opts.caFile != "/flag/ca.pem" || opts.insecure {
			t.Fatalf("parseConfig(override) = %+v", opts)
		}
	})

	t.Run("invalid_args_and_env_rejected", func(t *testing.T) {
		cases := []struct {
			name string
			args []string
			env  map[string]string
		}{
			{name: "extra_positional_args", args: []string{"http://127.0.0.1:13133/", "extra"}},
			{name: "unknown_flag", args: []string{"--unknown-flag"}},
			{name: "zero_timeout_flag", args: []string{"--timeout=0s"}},
			{name: "negative_timeout_flag", args: []string{"--timeout=-1s"}},
			{name: "invalid_timeout_env", env: map[string]string{envTimeout: "bogus"}},
			{name: "non_positive_timeout_env", env: map[string]string{envTimeout: "0s"}},
			{name: "invalid_insecure_env", env: map[string]string{envInsecure: "maybe"}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var stderr bytes.Buffer
				if _, err := parseConfig(tc.args, mapGetenv(tc.env), &stderr); err == nil {
					t.Fatalf("parseConfig(%v, %v) = nil error, want error", tc.args, tc.env)
				}
			})
		}
	})
}

func TestIsLoopbackHost(t *testing.T) {
	allowed := []string{
		"localhost",
		"LOCALHOST",
		"127.0.0.1",
		"127.0.0.2",
		"127.255.255.254",
		"::1",
		"::ffff:127.0.0.1",
	}
	for _, h := range allowed {
		if !isLoopbackHost(h) {
			t.Errorf("isLoopbackHost(%q) = false, want true", h)
		}
	}

	rejected := []string{
		"",
		"0.0.0.0",
		"::",
		"localhost.evil.com",
		"evil-localhost",
		"169.254.169.254",
		"::ffff:169.254.169.254",
		"::1%lo",
		"10.0.0.1",
		"example.com",
	}
	for _, h := range rejected {
		if isLoopbackHost(h) {
			t.Errorf("isLoopbackHost(%q) = true, want false", h)
		}
	}
}

func TestRunTLSAndTimeoutAndSecurityGuards(t *testing.T) {
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(tlsSrv.Close)
	caPath := writeServerCertPEM(t, tlsSrv)

	t.Run("https_without_ca_or_insecure_fails_verification", func(t *testing.T) {
		var stderr bytes.Buffer
		if code := run(context.Background(), []string{tlsSrv.URL}, mapGetenv(nil), &stderr); code != 1 {
			t.Fatalf("run(untrusted https) = %d (stderr=%q), want 1", code, stderr.String())
		}
	})

	t.Run("https_with_ca_file_flag_succeeds", func(t *testing.T) {
		var stderr bytes.Buffer
		args := []string{"--ca-file", caPath, "--timeout", "2s", tlsSrv.URL}
		if code := run(context.Background(), args, mapGetenv(nil), &stderr); code != 0 {
			t.Fatalf("run(--ca-file) = %d (stderr=%q), want 0", code, stderr.String())
		}
	})

	t.Run("https_with_ca_file_env_succeeds", func(t *testing.T) {
		var stderr bytes.Buffer
		env := map[string]string{envCAFile: caPath, envTimeout: "2s"}
		if code := run(context.Background(), []string{tlsSrv.URL}, mapGetenv(env), &stderr); code != 0 {
			t.Fatalf("run(HEALTHCHECK_CA_FILE) = %d (stderr=%q), want 0", code, stderr.String())
		}
	})

	t.Run("https_loopback_with_insecure_flag_and_env_succeeds", func(t *testing.T) {
		var stderr bytes.Buffer
		if code := run(context.Background(), []string{"--insecure", tlsSrv.URL}, mapGetenv(nil), &stderr); code != 0 {
			t.Fatalf("run(--insecure loopback) = %d (stderr=%q), want 0", code, stderr.String())
		}
		stderr.Reset()
		env := map[string]string{envInsecure: "true"}
		if code := run(context.Background(), []string{tlsSrv.URL}, mapGetenv(env), &stderr); code != 0 {
			t.Fatalf("run(HEALTHCHECK_INSECURE loopback) = %d (stderr=%q), want 0", code, stderr.String())
		}
	})

	t.Run("insecure_rejected_on_non_loopback_hosts", func(t *testing.T) {
		for _, target := range []string{
			"https://example.com/",
			"https://0.0.0.0:13133/",
			"https://localhost.evil.com:13133/",
			"https://[::ffff:169.254.169.254]:13133/",
		} {
			var stderr bytes.Buffer
			if code := run(context.Background(), []string{"--insecure", target}, mapGetenv(nil), &stderr); code != 1 {
				t.Fatalf("run(--insecure %s) = %d, want 1", target, code)
			}
			if !strings.Contains(stderr.String(), "loopback") {
				t.Errorf("run(--insecure %s) stderr = %q, want loopback error", target, stderr.String())
			}
		}
	})

	t.Run("ca_file_rejects_missing_dir_invalid_pem_and_oversized", func(t *testing.T) {
		tmp := t.TempDir()
		badPEM := filepath.Join(tmp, "bad.pem")
		if err := os.WriteFile(badPEM, []byte("not a pem cert"), 0o600); err != nil {
			t.Fatal(err)
		}
		oversized := filepath.Join(tmp, "huge.pem")
		if err := os.WriteFile(oversized, bytes.Repeat([]byte("A"), maxCAFileBytes+16), 0o600); err != nil {
			t.Fatal(err)
		}

		for _, tc := range []struct {
			name    string
			path    string
			wantSub string
		}{
			{name: "missing", path: filepath.Join(tmp, "missing.pem"), wantSub: "stat CA file"},
			{name: "directory", path: tmp, wantSub: "is a directory"},
			{name: "invalid_pem", path: badPEM, wantSub: "no valid PEM certificates"},
			{name: "oversized", path: oversized, wantSub: "exceeds maximum size"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var stderr bytes.Buffer
				code := run(context.Background(), []string{"--ca-file", tc.path, tlsSrv.URL}, mapGetenv(nil), &stderr)
				if code != 1 || !strings.Contains(stderr.String(), tc.wantSub) {
					t.Fatalf("run(--ca-file %s) = (%d, %q), want (1, containing %q)", tc.name, code, stderr.String(), tc.wantSub)
				}
			})
		}
	})

	t.Run("timeout_flag_bounds_slow_server", func(t *testing.T) {
		release := make(chan struct{})
		slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-release:
				w.WriteHeader(http.StatusOK)
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(func() {
			close(release)
			slowSrv.Close()
		})

		var stderr bytes.Buffer
		start := time.Now()
		code := run(context.Background(), []string{"--timeout=80ms", slowSrv.URL}, mapGetenv(nil), &stderr)
		elapsed := time.Since(start)
		if code != 1 {
			t.Fatalf("run(slow server) = %d, want 1", code)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("run(--timeout=80ms) took %v, want prompt timeout", elapsed)
		}
	})

	t.Run("usage_error_returns_exit_code_2", func(t *testing.T) {
		var stderr bytes.Buffer
		if code := run(context.Background(), []string{"http://127.0.0.1:13133/", "extra"}, mapGetenv(nil), &stderr); code != 2 {
			t.Fatalf("run(extra args) = %d, want 2", code)
		}
	})

	t.Run("control_char_and_empty_hostname_rejected", func(t *testing.T) {
		for _, bad := range []string{"http://127.0.0.1:13133/\r\nX: y", "http://:13133/"} {
			if _, err := validateTargetURL(bad); err == nil {
				t.Errorf("validateTargetURL(%q) = nil, want error", bad)
			}
		}
	})
}
