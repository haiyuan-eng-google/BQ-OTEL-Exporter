// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

// Command healthcheck is a minimal, shell-free HTTP readiness/liveness probe
// bundled into distroless container images for Docker healthchecks.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultTargetURL     = "http://127.0.0.1:13133/"
	defaultProbeTimeout  = 3 * time.Second
	maxCAFileBytes       = 1 << 20
	maxDrainResponseBody = 4096

	envTimeout  = "HEALTHCHECK_TIMEOUT"
	envCAFile   = "HEALTHCHECK_CA_FILE"
	envInsecure = "HEALTHCHECK_INSECURE"
)

type probeOptions struct {
	target   string
	timeout  time.Duration
	caFile   string
	insecure bool
}

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Getenv, os.Stderr))
}

func run(ctx context.Context, args []string, getenv func(string) string, stderr io.Writer) int {
	opts, err := parseConfig(args, getenv, stderr)
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			_, _ = fmt.Fprintln(stderr, err)
		}
		return 2
	}
	if err := probeWithOptions(ctx, opts); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func parseConfig(args []string, getenv func(string) string, stderr io.Writer) (probeOptions, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	fs := flag.NewFlagSet("healthcheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		_, _ = fmt.Fprintf(stderr, "usage: healthcheck [--timeout duration] [--ca-file path] [--insecure] [url]\n")
		fs.PrintDefaults()
	}

	var (
		timeoutFlag  = defaultProbeTimeout
		caFileFlag   string
		insecureFlag bool
	)
	fs.DurationVar(&timeoutFlag, "timeout", defaultProbeTimeout, "probe timeout duration (env: HEALTHCHECK_TIMEOUT)")
	fs.StringVar(&caFileFlag, "ca-file", "", "PEM CA certificate bundle for HTTPS probes (env: HEALTHCHECK_CA_FILE)")
	fs.BoolVar(&insecureFlag, "insecure", false, "skip TLS verification on loopback targets only (env: HEALTHCHECK_INSECURE)")

	if err := fs.Parse(args); err != nil {
		return probeOptions{}, err
	}
	pos := fs.Args()
	if len(pos) > 1 {
		return probeOptions{}, fmt.Errorf("usage: healthcheck [--timeout duration] [--ca-file path] [--insecure] [url]: unexpected extra arguments (%d)", len(pos))
	}

	setFlags := make(map[string]bool, 3)
	fs.Visit(func(f *flag.Flag) {
		setFlags[f.Name] = true
	})

	opts := probeOptions{
		target:   defaultTargetURL,
		timeout:  timeoutFlag,
		caFile:   caFileFlag,
		insecure: insecureFlag,
	}
	if len(pos) == 1 && pos[0] != "" {
		opts.target = pos[0]
	}

	if !setFlags["timeout"] {
		if raw := strings.TrimSpace(getenv(envTimeout)); raw != "" {
			d, err := time.ParseDuration(raw)
			if err != nil {
				return probeOptions{}, fmt.Errorf("invalid %s %q: %w", envTimeout, raw, err)
			}
			opts.timeout = d
		}
	}
	if opts.timeout <= 0 {
		return probeOptions{}, fmt.Errorf("invalid healthcheck timeout %v: must be positive", opts.timeout)
	}

	if !setFlags["ca-file"] {
		opts.caFile = strings.TrimSpace(getenv(envCAFile))
	}

	if !setFlags["insecure"] {
		if raw := strings.TrimSpace(getenv(envInsecure)); raw != "" {
			v, err := strconv.ParseBool(raw)
			if err != nil {
				return probeOptions{}, fmt.Errorf("invalid %s %q: %w", envInsecure, raw, err)
			}
			opts.insecure = v
		}
	}

	return opts, nil
}

func validateTargetURL(raw string) (*url.URL, error) {
	for i := 0; i < len(raw); i++ {
		if raw[i] < 0x20 || raw[i] == 0x7f {
			return nil, errors.New("invalid healthcheck URL: contains control character")
		}
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("parsing healthcheck URL: %w", err)
	}
	switch u.Scheme {
	case "http", "https":
	default:
		return nil, fmt.Errorf("invalid healthcheck URL scheme %q: must be http or https", u.Scheme)
	}
	if u.Host == "" || u.Hostname() == "" {
		return nil, errors.New("invalid healthcheck URL: missing host")
	}
	return u, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	if err != nil || addr.Zone() != "" {
		return false
	}
	return addr.Unmap().IsLoopback()
}

func loadCACertPool(path string) (*x509.CertPool, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat CA file %q: %w", path, err)
	}
	if info.IsDir() {
		return nil, fmt.Errorf("CA file %q is a directory", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("opening CA file %q: %w", path, err)
	}
	defer func() {
		_ = f.Close()
	}()
	data, err := io.ReadAll(io.LimitReader(f, maxCAFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("reading CA file %q: %w", path, err)
	}
	if len(data) > maxCAFileBytes {
		return nil, fmt.Errorf("CA file %q exceeds maximum size of %d bytes", path, maxCAFileBytes)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("CA file %q contains no valid PEM certificates", path)
	}
	return pool, nil
}

func probe(parent context.Context, target string, timeout time.Duration) error {
	return probeWithOptions(parent, probeOptions{
		target:  target,
		timeout: timeout,
	})
}

func probeWithOptions(parent context.Context, opts probeOptions) error {
	if opts.timeout <= 0 {
		return fmt.Errorf("invalid healthcheck timeout %v: must be positive", opts.timeout)
	}
	u, err := validateTargetURL(opts.target)
	if err != nil {
		return err
	}
	if opts.insecure && !isLoopbackHost(u.Hostname()) {
		return fmt.Errorf("insecure TLS skip-verify is only allowed for loopback hosts, got %q", u.Hostname())
	}

	var tlsCfg *tls.Config
	if opts.caFile != "" || opts.insecure {
		tlsCfg = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
		if opts.caFile != "" {
			pool, err := loadCACertPool(opts.caFile)
			if err != nil {
				return err
			}
			tlsCfg.RootCAs = pool
		}
		if opts.insecure {
			tlsCfg.InsecureSkipVerify = true
		}
	}

	redactedTarget := u.Redacted()

	ctx, cancel := context.WithTimeout(parent, opts.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return fmt.Errorf("building healthcheck request: %w", err)
	}
	transport := &http.Transport{
		DisableKeepAlives: true,
		TLSClientConfig:   tlsCfg,
	}
	defer transport.CloseIdleConnections()

	client := &http.Client{
		Timeout:   opts.timeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("probing %s: %w", redactedTarget, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainResponseBody))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("unhealthy status %d from %s", resp.StatusCode, redactedTarget)
	}
	return nil
}
