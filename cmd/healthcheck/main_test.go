// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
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

func generateTestCA(t *testing.T, commonName string) (*x509.Certificate, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey(%s): %v", commonName, err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			CommonName: commonName,
		},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate(%s): %v", commonName, err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate(%s): %v", commonName, err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: der,
	})
	return cert, pemBytes
}

type stubResolver struct {
	ips   []net.IPAddr
	err   error
	calls atomic.Int32
}

func (s *stubResolver) LookupIPAddr(_ context.Context, _ string) ([]net.IPAddr, error) {
	s.calls.Add(1)
	if s.err != nil {
		return nil, s.err
	}
	return s.ips, nil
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

	t.Run("env_fallbacks_ca_file_and_timeout_applied", func(t *testing.T) {
		var stderr bytes.Buffer
		env := map[string]string{
			envTimeout: "5s",
			envCAFile:  "/etc/certs/ca.pem",
		}
		opts, err := parseConfig([]string{"https://127.0.0.1:13133/"}, mapGetenv(env), &stderr)
		if err != nil {
			t.Fatalf("parseConfig(env ca-file) error = %v", err)
		}
		if opts.timeout != 5*time.Second || opts.caFile != "/etc/certs/ca.pem" || opts.insecure {
			t.Fatalf("parseConfig(env ca-file) = %+v, want timeout=5s caFile=/etc/certs/ca.pem insecure=false", opts)
		}
	})

	t.Run("env_fallbacks_insecure_and_timeout_applied", func(t *testing.T) {
		var stderr bytes.Buffer
		env := map[string]string{
			envTimeout:  "5s",
			envInsecure: "true",
		}
		opts, err := parseConfig([]string{"https://127.0.0.1:13133/"}, mapGetenv(env), &stderr)
		if err != nil {
			t.Fatalf("parseConfig(env insecure) error = %v", err)
		}
		if opts.timeout != 5*time.Second || opts.caFile != "" || !opts.insecure {
			t.Fatalf("parseConfig(env insecure) = %+v, want timeout=5s caFile=\"\" insecure=true", opts)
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

	t.Run("explicit_empty_ca_file_flag_overrides_env_for_insecure", func(t *testing.T) {
		var stderr bytes.Buffer
		env := map[string]string{
			envCAFile: "/env/ca.pem",
		}
		opts, err := parseConfig([]string{"--ca-file=", "--insecure", "https://127.0.0.1:13133/"}, mapGetenv(env), &stderr)
		if err != nil {
			t.Fatalf("parseConfig(--ca-file= --insecure) error = %v", err)
		}
		if opts.caFile != "" || !opts.insecure {
			t.Fatalf("parseConfig(--ca-file= --insecure) = %+v, want caFile=\"\" insecure=true", opts)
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
			{name: "ca_file_and_insecure_flags", args: []string{"--ca-file=/a.pem", "--insecure"}},
			{name: "ca_file_and_insecure_env", env: map[string]string{envCAFile: "/a.pem", envInsecure: "true"}},
			{name: "ca_file_flag_and_insecure_env", args: []string{"--ca-file=/a.pem"}, env: map[string]string{envInsecure: "true"}},
			{name: "ca_file_env_and_insecure_flag", args: []string{"--insecure"}, env: map[string]string{envCAFile: "/a.pem"}},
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
			{name: "missing", path: filepath.Join(tmp, "missing.pem"), wantSub: "opening CA file"},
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

	t.Run("https_with_wrong_ca_file_fails", func(t *testing.T) {
		_, wrongCAPEM := generateTestCA(t, "Unrelated Root CA")
		wrongCAPath := filepath.Join(t.TempDir(), "wrong-ca.pem")
		if err := os.WriteFile(wrongCAPath, wrongCAPEM, 0o600); err != nil {
			t.Fatalf("WriteFile(wrong-ca.pem): %v", err)
		}

		var stderr bytes.Buffer
		if code := run(context.Background(), []string{"--ca-file", wrongCAPath, tlsSrv.URL}, mapGetenv(nil), &stderr); code != 1 {
			t.Fatalf("run(wrong --ca-file) = %d (stderr=%q), want 1", code, stderr.String())
		}
	})

	t.Run("ca_file_and_insecure_rejected_with_exit_code_2", func(t *testing.T) {
		cases := []struct {
			name string
			args []string
			env  map[string]string
		}{
			{name: "both_flags", args: []string{"--ca-file", caPath, "--insecure", tlsSrv.URL}},
			{name: "both_env", args: []string{tlsSrv.URL}, env: map[string]string{envCAFile: caPath, envInsecure: "true"}},
			{name: "flag_ca_env_insecure", args: []string{"--ca-file", caPath, tlsSrv.URL}, env: map[string]string{envInsecure: "true"}},
			{name: "env_ca_flag_insecure", args: []string{"--insecure", tlsSrv.URL}, env: map[string]string{envCAFile: caPath}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var stderr bytes.Buffer
				code := run(context.Background(), tc.args, mapGetenv(tc.env), &stderr)
				if code != 2 {
					t.Fatalf("run(%s) = %d (stderr=%q), want 2", tc.name, code, stderr.String())
				}
				if !strings.Contains(stderr.String(), "--ca-file") || !strings.Contains(stderr.String(), "--insecure") {
					t.Errorf("run(%s) stderr = %q, want diagnostic naming --ca-file and --insecure", tc.name, stderr.String())
				}
			})
		}

		if err := probeWithOptions(context.Background(), probeOptions{
			target:   tlsSrv.URL,
			timeout:  time.Second,
			caFile:   caPath,
			insecure: true,
		}); err == nil {
			t.Fatal("probeWithOptions(caFile + insecure) = nil, want error")
		}
	})

	t.Run("https_localhost_with_insecure_succeeds", func(t *testing.T) {
		u, err := url.Parse(tlsSrv.URL)
		if err != nil {
			t.Fatalf("url.Parse(%q): %v", tlsSrv.URL, err)
		}
		localhostURL := "https://localhost:" + u.Port() + "/"
		var stderr bytes.Buffer
		if code := run(context.Background(), []string{"--insecure", localhostURL}, mapGetenv(nil), &stderr); code != 0 {
			t.Fatalf("run(--insecure %s) = %d (stderr=%q), want 0", localhostURL, code, stderr.String())
		}
	})

	t.Run("https_ipv6_loopback_with_insecure_succeeds", func(t *testing.T) {
		ln, err := net.Listen("tcp6", "[::1]:0")
		if err != nil {
			t.Skipf("IPv6 loopback unavailable: %v", err)
		}
		ipv6Srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		ipv6Srv.Listener = ln
		ipv6Srv.StartTLS()
		t.Cleanup(ipv6Srv.Close)

		var stderr bytes.Buffer
		if code := run(context.Background(), []string{"--insecure", ipv6Srv.URL}, mapGetenv(nil), &stderr); code != 0 {
			t.Fatalf("run(--insecure %s) = %d (stderr=%q), want 0", ipv6Srv.URL, code, stderr.String())
		}
	})

	t.Run("flag_parse_error_printed_once", func(t *testing.T) {
		var stderr bytes.Buffer
		code := run(context.Background(), []string{"--unknown-flag"}, mapGetenv(nil), &stderr)
		if code != 2 {
			t.Fatalf("run(--unknown-flag) = %d, want 2", code)
		}
		if got := strings.Count(stderr.String(), "flag provided but not defined"); got != 1 {
			t.Fatalf("flag parse error printed %d times in %q, want 1", got, stderr.String())
		}
	})

	t.Run("help_prints_usage_once_with_system_roots_help_text", func(t *testing.T) {
		var stderr bytes.Buffer
		code := run(context.Background(), []string{"--help"}, mapGetenv(nil), &stderr)
		if code != 2 {
			t.Fatalf("run(--help) = %d, want 2", code)
		}
		out := stderr.String()
		if got := strings.Count(out, "usage: healthcheck"); got != 1 {
			t.Fatalf("usage printed %d times in %q, want 1", got, out)
		}
		if !strings.Contains(out, "appended to system roots") {
			t.Errorf("help text missing system roots append semantics: %q", out)
		}
		if strings.Contains(out, "help requested") {
			t.Errorf("help output unexpectedly printed flag.ErrHelp: %q", out)
		}
	})

	t.Run("slow_response_body_does_not_delay_healthy_probe", func(t *testing.T) {
		release := make(chan struct{})
		slowBodySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusOK)
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(func() {
			close(release)
			slowBodySrv.Close()
		})

		var stderr bytes.Buffer
		start := time.Now()
		code := run(context.Background(), []string{"--timeout=2s", slowBodySrv.URL}, mapGetenv(nil), &stderr)
		elapsed := time.Since(start)
		if code != 0 {
			t.Fatalf("run(slow body) = %d (stderr=%q), want 0", code, stderr.String())
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("run(slow body) took %v, want prompt return without draining body", elapsed)
		}
	})

	t.Run("https_negotiates_http2_for_ca_file_and_insecure", func(t *testing.T) {
		var gotProtoMajor atomic.Int32
		h2Srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotProtoMajor.Store(int32(r.ProtoMajor))
			w.WriteHeader(http.StatusOK)
		}))
		h2Srv.EnableHTTP2 = true
		h2Srv.StartTLS()
		t.Cleanup(h2Srv.Close)
		h2CAPath := writeServerCertPEM(t, h2Srv)

		for _, tc := range []struct {
			name string
			args []string
		}{
			{name: "ca_file", args: []string{"--ca-file", h2CAPath, h2Srv.URL}},
			{name: "insecure", args: []string{"--insecure", h2Srv.URL}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				gotProtoMajor.Store(0)
				var stderr bytes.Buffer
				if code := run(context.Background(), tc.args, mapGetenv(nil), &stderr); code != 0 {
					t.Fatalf("run(%s HTTP/2) = %d (stderr=%q), want 0", tc.name, code, stderr.String())
				}
				if got := gotProtoMajor.Load(); got != 2 {
					t.Fatalf("run(%s HTTP/2) negotiated HTTP/%d, want HTTP/2", tc.name, got)
				}
			})
		}
	})
}

func TestLoadCACertPoolAppendAndFallback(t *testing.T) {
	caA, caAPEM := generateTestCA(t, "Test Root CA A")
	caB, caBPEM := generateTestCA(t, "Test Root CA B")
	caC, _ := generateTestCA(t, "Test Root CA C")

	tmp := t.TempDir()
	caBPath := filepath.Join(tmp, "ca-b.pem")
	if err := os.WriteFile(caBPath, caBPEM, 0o600); err != nil {
		t.Fatalf("WriteFile(ca-b.pem): %v", err)
	}

	t.Run("appends_custom_ca_to_base_pool", func(t *testing.T) {
		pool, err := loadCACertPoolWithBase(caBPath, func() (*x509.CertPool, error) {
			base := x509.NewCertPool()
			base.AppendCertsFromPEM(caAPEM)
			return base, nil
		})
		if err != nil {
			t.Fatalf("loadCACertPoolWithBase() error = %v", err)
		}
		if _, err := caA.Verify(x509.VerifyOptions{Roots: pool}); err != nil {
			t.Errorf("base pool CA A failed verification after append: %v", err)
		}
		if _, err := caB.Verify(x509.VerifyOptions{Roots: pool}); err != nil {
			t.Errorf("appended CA B failed verification: %v", err)
		}
		if _, err := caC.Verify(x509.VerifyOptions{Roots: pool}); err == nil {
			t.Errorf("unrelated CA C unexpectedly verified against pool")
		}
	})

	t.Run("fallback_to_empty_pool_on_base_error", func(t *testing.T) {
		pool, err := loadCACertPoolWithBase(caBPath, func() (*x509.CertPool, error) {
			return nil, errors.New("system cert pool unavailable")
		})
		if err != nil {
			t.Fatalf("loadCACertPoolWithBase(err) error = %v", err)
		}
		if _, err := caB.Verify(x509.VerifyOptions{Roots: pool}); err != nil {
			t.Errorf("appended CA B failed verification after fallback: %v", err)
		}
		if _, err := caA.Verify(x509.VerifyOptions{Roots: pool}); err == nil {
			t.Errorf("unrelated CA A unexpectedly verified after fallback")
		}
	})

	t.Run("fallback_to_empty_pool_on_nil_base", func(t *testing.T) {
		pool, err := loadCACertPoolWithBase(caBPath, func() (*x509.CertPool, error) {
			return nil, nil
		})
		if err != nil {
			t.Fatalf("loadCACertPoolWithBase(nil) error = %v", err)
		}
		if _, err := caB.Verify(x509.VerifyOptions{Roots: pool}); err != nil {
			t.Errorf("appended CA B failed verification after nil fallback: %v", err)
		}
	})

	t.Run("default_loader_uses_system_pool_and_appends", func(t *testing.T) {
		pool, err := loadCACertPool(caBPath)
		if err != nil {
			t.Fatalf("loadCACertPool() error = %v", err)
		}
		if _, err := caB.Verify(x509.VerifyOptions{Roots: pool}); err != nil {
			t.Errorf("appended CA B failed verification: %v", err)
		}
		if _, err := caC.Verify(x509.VerifyOptions{Roots: pool}); err == nil {
			t.Errorf("unrelated CA C unexpectedly verified")
		}
		if sysPool, sysErr := x509.SystemCertPool(); sysErr == nil && sysPool != nil && !sysPool.Equal(x509.NewCertPool()) {
			onlyCustom := x509.NewCertPool()
			onlyCustom.AppendCertsFromPEM(caBPEM)
			if pool.Equal(onlyCustom) {
				t.Errorf("loadCACertPool() replaced system roots instead of appending to them")
			}
		}
	})

	t.Run("symlink_to_regular_file_succeeds", func(t *testing.T) {
		linkPath := filepath.Join(tmp, "ca-link.pem")
		if err := os.Symlink(caBPath, linkPath); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}
		pool, err := loadCACertPoolWithBase(linkPath, func() (*x509.CertPool, error) {
			return x509.NewCertPool(), nil
		})
		if err != nil {
			t.Fatalf("loadCACertPoolWithBase(symlink) error = %v", err)
		}
		if _, err := caB.Verify(x509.VerifyOptions{Roots: pool}); err != nil {
			t.Errorf("CA B via symlink failed verification: %v", err)
		}
	})

	t.Run("non_regular_file_rejected", func(t *testing.T) {
		info, err := os.Stat("/dev/null")
		if err != nil || info.Mode().IsRegular() {
			t.Skip("/dev/null unavailable as non-regular device")
		}
		if _, err := loadCACertPool("/dev/null"); err == nil || !strings.Contains(err.Error(), "not a regular file") {
			t.Fatalf("loadCACertPool(/dev/null) = %v, want non-regular file error", err)
		}
	})
}

func TestLoopbackDialContextAndInsecureResolution(t *testing.T) {
	t.Run("rejects_non_loopback_and_mixed_and_empty_and_error_resolutions", func(t *testing.T) {
		cases := []struct {
			name    string
			addr    string
			res     *stubResolver
			wantSub string
		}{
			{
				name:    "single_non_loopback",
				addr:    "localhost:8443",
				res:     &stubResolver{ips: []net.IPAddr{{IP: net.ParseIP("198.51.100.10")}}},
				wantSub: "non-loopback",
			},
			{
				name: "mixed_loopback_and_non_loopback",
				addr: "localhost:8443",
				res: &stubResolver{ips: []net.IPAddr{
					{IP: net.ParseIP("127.0.0.1")},
					{IP: net.ParseIP("198.51.100.10")},
				}},
				wantSub: "non-loopback",
			},
			{
				name:    "zoned_loopback",
				addr:    "localhost:8443",
				res:     &stubResolver{ips: []net.IPAddr{{IP: net.ParseIP("::1"), Zone: "lo"}}},
				wantSub: "zoned",
			},
			{
				name:    "empty_resolution",
				addr:    "localhost:8443",
				res:     &stubResolver{ips: nil},
				wantSub: "no addresses",
			},
			{
				name:    "resolution_error",
				addr:    "localhost:8443",
				res:     &stubResolver{err: errors.New("dns failure")},
				wantSub: "dns failure",
			},
			{
				name:    "non_loopback_ip_literal",
				addr:    "198.51.100.10:8443",
				res:     &stubResolver{},
				wantSub: "non-loopback",
			},
			{
				name:    "non_loopback_hostname",
				addr:    "example.com:8443",
				res:     &stubResolver{},
				wantSub: "non-loopback",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var dialCalls atomic.Int32
				dialFn := func(context.Context, string, string) (net.Conn, error) {
					dialCalls.Add(1)
					return nil, errors.New("unexpected dial")
				}
				dc := newLoopbackDialContext(tc.res, dialFn)
				conn, err := dc(context.Background(), "tcp", tc.addr)
				if conn != nil {
					_ = conn.Close()
				}
				if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
					t.Fatalf("DialContext(%s) = %v, want error containing %q", tc.addr, err, tc.wantSub)
				}
				if dialCalls.Load() != 0 {
					t.Fatalf("DialContext(%s) attempted %d dials, want 0", tc.addr, dialCalls.Load())
				}
			})
		}
	})

	t.Run("dials_only_verified_loopback_ips_with_dual_stack_fallback", func(t *testing.T) {
		res := &stubResolver{
			ips: []net.IPAddr{
				{IP: net.ParseIP("::1")},
				{IP: net.ParseIP("127.0.0.1")},
				{IP: net.ParseIP("127.0.0.1")},
			},
		}
		var dialed []string
		dialFn := func(_ context.Context, _, addr string) (net.Conn, error) {
			dialed = append(dialed, addr)
			if addr == "127.0.0.1:8443" {
				c1, c2 := net.Pipe()
				_ = c2.Close()
				return c1, nil
			}
			return nil, errors.New("connection refused")
		}
		dc := newLoopbackDialContext(res, dialFn)
		conn, err := dc(context.Background(), "tcp", "localhost:8443")
		if err != nil {
			t.Fatalf("DialContext(localhost) error = %v", err)
		}
		_ = conn.Close()
		want := []string{"[::1]:8443", "127.0.0.1:8443"}
		if !reflect.DeepEqual(dialed, want) {
			t.Fatalf("dialed addresses = %v, want %v", dialed, want)
		}
	})

	t.Run("probeWithOptions_wires_loopback_dial_context_and_blocks_non_loopback_localhost", func(t *testing.T) {
		var hits atomic.Int32
		tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(tlsSrv.Close)

		u, err := url.Parse(tlsSrv.URL)
		if err != nil {
			t.Fatalf("url.Parse(%q): %v", tlsSrv.URL, err)
		}
		localhostURL := "https://localhost:" + u.Port() + "/"

		poisonedResolver := &stubResolver{
			ips: []net.IPAddr{
				{IP: net.ParseIP("127.0.0.1")},
				{IP: net.ParseIP("203.0.113.5")},
			},
		}
		err = probeWithOptions(context.Background(), probeOptions{
			target:   localhostURL,
			timeout:  time.Second,
			insecure: true,
			resolver: poisonedResolver,
		})
		if err == nil || !strings.Contains(err.Error(), "non-loopback") {
			t.Fatalf("probeWithOptions(poisoned localhost) = %v, want non-loopback error", err)
		}
		if hits.Load() != 0 {
			t.Fatalf("server received %d hits on poisoned localhost, want 0", hits.Load())
		}

		dualStackResolver := &stubResolver{
			ips: []net.IPAddr{
				{IP: net.ParseIP("::1")},
				{IP: net.ParseIP("127.0.0.1")},
			},
		}
		if err := probeWithOptions(context.Background(), probeOptions{
			target:   localhostURL,
			timeout:  time.Second,
			insecure: true,
			resolver: dualStackResolver,
		}); err != nil {
			t.Fatalf("probeWithOptions(dual-stack localhost) = %v, want nil", err)
		}
		if hits.Load() != 1 {
			t.Fatalf("server received %d hits, want 1", hits.Load())
		}
	})
}

func TestDefaultTransportTLS12Floor(t *testing.T) {
	t.Run("default_https_transport_sets_tls12_floor_and_http2", func(t *testing.T) {
		tr, err := buildTransport(probeOptions{
			target:  "https://127.0.0.1:13133/",
			timeout: time.Second,
		})
		if err != nil {
			t.Fatalf("buildTransport(default) error = %v", err)
		}
		if tr.TLSClientConfig == nil {
			t.Fatal("default transport TLSClientConfig = nil, want non-nil with MinVersion TLS 1.2")
		}
		if tr.TLSClientConfig.MinVersion != tls.VersionTLS12 {
			t.Errorf("default transport MinVersion = %#x, want %#x (TLS 1.2)", tr.TLSClientConfig.MinVersion, tls.VersionTLS12)
		}
		if tr.TLSClientConfig.InsecureSkipVerify {
			t.Error("default transport InsecureSkipVerify = true, want false")
		}
		if tr.TLSClientConfig.RootCAs != nil {
			t.Error("default transport RootCAs != nil, want nil (system roots)")
		}
		if !tr.DisableKeepAlives {
			t.Error("default transport DisableKeepAlives = false, want true")
		}
		if !tr.ForceAttemptHTTP2 {
			t.Error("default transport ForceAttemptHTTP2 = false, want true")
		}
	})

	t.Run("tls11_only_server_rejected_across_default_ca_and_insecure_paths", func(t *testing.T) {
		tls11Srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		tls11Srv.TLS = &tls.Config{
			MinVersion: tls.VersionTLS10,
			MaxVersion: tls.VersionTLS11,
		}
		tls11Srv.StartTLS()
		t.Cleanup(tls11Srv.Close)
		caPath := writeServerCertPEM(t, tls11Srv)

		for _, tc := range []struct {
			name string
			args []string
		}{
			{name: "default_https", args: []string{tls11Srv.URL}},
			{name: "ca_file", args: []string{"--ca-file", caPath, tls11Srv.URL}},
			{name: "insecure", args: []string{"--insecure", tls11Srv.URL}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var stderr bytes.Buffer
				code := run(context.Background(), tc.args, mapGetenv(nil), &stderr)
				if code != 1 {
					t.Fatalf("run(%s against TLS 1.1) = %d (stderr=%q), want 1", tc.name, code, stderr.String())
				}
				if !strings.Contains(stderr.String(), "protocol version") {
					t.Errorf("run(%s against TLS 1.1) stderr = %q, want protocol version error", tc.name, stderr.String())
				}
			})
		}
	})
}
