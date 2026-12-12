// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package repocheck // import "github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/tools/repocheck"

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"text/template"
	"text/template/parse"
	"time"

	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configstorage"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"gopkg.in/yaml.v3"

	bigqueryexporter "github.com/GoogleCloudPlatform/BQ-OTEL-Exporter"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/metadata"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/schema"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/testfakes/bqfake"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/testsupport"
)

func exporterConfigKeys() []string {
	rt := reflect.TypeFor[bigqueryexporter.Config]()
	pkgPath := rt.PkgPath()
	var keys []string
	var walk func(rt reflect.Type, prefix string)
	walk = func(rt reflect.Type, prefix string) {
		for i := range rt.NumField() {
			field := rt.Field(i)
			name, opts, _ := strings.Cut(field.Tag.Get("mapstructure"), ",")
			if name == "-" {
				continue
			}
			if slices.Contains(strings.Split(opts, ","), "squash") {
				walk(field.Type, prefix)
				continue
			}
			if name == "" {
				continue
			}
			path := prefix + name
			if field.Type.Kind() == reflect.Struct && field.Type.PkgPath() == pkgPath {
				walk(field.Type, path+".")
				continue
			}
			keys = append(keys, path)
		}
	}
	walk(rt, "")
	sort.Strings(keys)
	return keys
}

func presentExporterKeys(section map[string]any, options map[string]bool, prefix string) []string {
	var present []string
	for key, value := range section {
		path := prefix + key
		if options[path] {
			present = append(present, path)
			continue
		}
		if nested, ok := value.(map[string]any); ok {
			present = append(present, presentExporterKeys(nested, options, path+".")...)
		}
	}
	sort.Strings(present)
	return present
}

func exporterKeySet() map[string]bool {
	set := map[string]bool{}
	for _, key := range exporterConfigKeys() {
		set[key] = true
	}
	return set
}

func configureFakeLogsEndpoint(cfg *bigqueryexporter.Config, srv *bqfake.Server) {
	cfg.AutoCreate = bigqueryexporter.AutoCreateConfig{}
	cfg.Endpoint = bigqueryexporter.EndpointConfig{
		URL:                   srv.Addr(),
		Insecure:              true,
		WithoutAuthentication: true,
	}
}

func configInventorySinceByKey(t *testing.T) map[string]string {
	t.Helper()
	raw := docsNormalizeEOL(testsupport.ReadRepoText(t, "docs/config-inventory.md"))
	out := map[string]string{}
	inSection, inTable, headerSep := false, false, false
	for line := range strings.SplitSeq(raw, "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case trimmed == "## Keys":
			inSection = true
			continue
		case !inSection:
			continue
		case strings.HasPrefix(trimmed, "## "):
			return out
		case !strings.HasPrefix(trimmed, "|"):
			if inTable {
				return out
			}
			continue
		}
		inTable = true
		cells := strings.Split(strings.Trim(trimmed, "|"), "|")
		for i := range cells {
			cells[i] = strings.Trim(strings.TrimSpace(cells[i]), "`")
		}
		if !headerSep {
			if strings.HasPrefix(cells[0], "---") {
				headerSep = true
			}
			continue
		}
		if len(cells) >= 4 {
			out[cells[0]] = cells[3]
		}
	}
	return out
}

// deployEnvironment holds the values the deploy templates read from the
// environment (the example config, Compose, Cloud Run and the Helm ConfigMap
// all take the destination from BQ_PROJECT, BQ_DATASET and BQ_LOCATION).
var deployEnvironment = strings.NewReplacer(
	"${env:BQ_PROJECT}", "my-project",
	"${env:BQ_DATASET}", "otel",
	"${env:BQ_LOCATION}", "US",
)

// expandDeployEnv resolves the environment references a template contains and
// fails when it contains one this test does not provide.
func expandDeployEnv(t *testing.T, name, text string) string {
	t.Helper()
	out := deployEnvironment.Replace(text)
	if i := strings.Index(out, "${"); i >= 0 {
		t.Fatalf("%s references an unexpected placeholder near %q", name, out[i:min(len(out), i+40)])
	}
	return out
}

// exampleCollectorConfig returns the bundled example Collector configuration
// with its environment references resolved.
func exampleCollectorConfig(t *testing.T) map[string]any {
	t.Helper()
	const path = "example/otel-collector-config.yml"
	return testsupport.ParseYAMLMap(t, path, expandDeployEnv(t, path, testsupport.ReadRepoText(t, path)))
}

// exporterBlock returns the exporters::<id> section of a Collector
// configuration.
func exporterBlock(t *testing.T, conf *confmap.Conf, id string) map[string]any {
	t.Helper()
	sub, err := conf.Sub("exporters::" + id)
	if err != nil {
		t.Fatalf("reading exporters::%s: %v", id, err)
	}
	block := sub.ToStringMap()
	if len(block) == 0 {
		t.Fatalf("the configuration has no exporters::%s section", id)
	}
	return block
}

// decodeExporterConfig decodes an exporter section onto the factory defaults
// the way the Collector does, where an unknown or mistyped key is an error, and
// then runs both cfg.Validate and confmap.Validate (which recursively validates
// sending_queue, sending_queue.batch, retry_on_failure, and timeout). It is the
// check that a collector started with the configuration would accept it.
func decodeExporterConfig(t *testing.T, name string, section map[string]any) *bigqueryexporter.Config {
	t.Helper()
	cfg := bigqueryexporter.CreateDefaultConfig().(*bigqueryexporter.Config)
	if err := confmap.NewFromStringMap(section).Unmarshal(cfg); err != nil {
		t.Fatalf("%s: the bigquery exporter section does not decode: %v", name, err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("%s: the bigquery exporter configuration is invalid: %v", name, err)
	}
	if err := confmap.Validate(cfg); err != nil {
		t.Fatalf("%s: the collector exporter configuration is invalid: %v", name, err)
	}
	return cfg
}

// applyCollectorYAML merges one `--config=yaml:<document>` argument over conf.
// Keys may be written as `a::b::c`, which the Collector expands to nested maps.
func applyCollectorYAML(t *testing.T, conf *confmap.Conf, document string) {
	t.Helper()
	var overlay map[string]any
	if err := yaml.Unmarshal([]byte(document), &overlay); err != nil {
		t.Fatalf("overlay %q is not valid YAML: %v", document, err)
	}
	if err := conf.Merge(confmap.NewFromStringMap(overlay)); err != nil {
		t.Fatalf("merging overlay %q: %v", document, err)
	}
}

// applyCollectorSet merges one `--set=a.b.c=value` argument over conf. The
// Collector turns it into the `yaml:` document `a::b::c: value`, so the value
// is parsed as YAML and replaces whatever the configuration had.
func applyCollectorSet(t *testing.T, conf *confmap.Conf, arg string) {
	t.Helper()
	spec, ok := strings.CutPrefix(arg, "--set=")
	if !ok {
		t.Fatalf("%q is not a --set argument", arg)
	}
	key, value, ok := strings.Cut(spec, "=")
	if !ok {
		t.Fatalf("--set argument %q has no value", arg)
	}
	applyCollectorYAML(t, conf, strings.ReplaceAll(key, ".", "::")+": "+value)
}

func TestExampleCollectorConfigDecodesAndWiresEverySignal(t *testing.T) {
	doc := exampleCollectorConfig(t)
	exporters, _ := doc["exporters"].(map[string]any)
	var bigquery []string
	for id := range exporters {
		if id == "bigquery" || strings.HasPrefix(id, "bigquery/") {
			bigquery = append(bigquery, id)
		}
	}
	if !slices.Equal(bigquery, []string{"bigquery"}) {
		t.Fatalf("the example configures the bigquery exporters %v, want exactly bigquery", bigquery)
	}
	cfg := decodeExporterConfig(t, "example config", exporters["bigquery"].(map[string]any))

	// auto_create is what the image does by default, and the views and indexes
	// stay opt-in, so a Cloud Run service that turns table creation off does
	// not inherit an option that requires it.
	if !cfg.AutoCreate.Dataset || !cfg.AutoCreate.Tables {
		t.Errorf("example auto_create = %+v, want dataset and tables creation on", cfg.AutoCreate)
	}
	if cfg.AutoCreate.CompanionViews || cfg.AutoCreate.SearchIndexes {
		t.Errorf("example auto_create = %+v, want companion_views and search_indexes off (documented as opt-in)", cfg.AutoCreate)
	}
	for _, signal := range []string{"traces", "logs", "metrics"} {
		pipeline := testsupport.YAMLPath(doc, "service", "pipelines", signal)
		if pipeline == nil {
			t.Errorf("the example has no %s pipeline", signal)
			continue
		}
		if got := testsupport.YAMLPath(pipeline, "exporters"); !reflect.DeepEqual(got, []any{"bigquery"}) {
			t.Errorf("%s pipeline exporters = %v, want [bigquery]", signal, got)
		}
		if got := testsupport.YAMLPath(pipeline, "receivers"); !reflect.DeepEqual(got, []any{"otlp"}) {
			t.Errorf("%s pipeline receivers = %v, want [otlp]", signal, got)
		}
	}
	if cfg.Metrics.Table != "otel_metrics" || cfg.Traces.Table != "otel_spans" || cfg.Logs.Table != "otel_logs" {
		t.Errorf("example tables = %q, %q, %q", cfg.Traces.Table, cfg.Logs.Table, cfg.Metrics.Table)
	}
}

func TestHighVolumeLogsExampleConfigDecodesAndWiresTrimmingProcessors(t *testing.T) {
	const path = "example/otel-collector-high-volume-logs.yaml"
	doc := testsupport.ParseYAMLMap(t, path, expandDeployEnv(t, path, testsupport.ReadRepoText(t, path)))
	exporters, _ := doc["exporters"].(map[string]any)
	section, ok := exporters["bigquery"].(map[string]any)
	if !ok {
		t.Fatalf("%s has no exporters::bigquery mapping", path)
	}
	cfg := decodeExporterConfig(t, path, section)
	if cfg.Logs.Table != "otel_logs" {
		t.Errorf("%s logs.table = %q, want otel_logs", path, cfg.Logs.Table)
	}
	if cfg.Write.StreamPoolSize != 8 {
		t.Errorf("%s write.stream_pool_size = %d, want 8", path, cfg.Write.StreamPoolSize)
	}
	if !cfg.Write.Backpressure.Enabled {
		t.Errorf("%s write.backpressure.enabled = false, want true", path)
	}
	pipeline := testsupport.YAMLPath(doc, "service", "pipelines", "logs")
	if pipeline == nil {
		t.Fatalf("%s has no service.pipelines.logs", path)
	}
	wantProcessors := []any{
		"memory_limiter",
		"resource/trim_access_logs",
		"attributes/trim_access_logs",
		"transform/trim_access_logs",
		"batch",
	}
	if got := testsupport.YAMLPath(pipeline, "processors"); !reflect.DeepEqual(got, wantProcessors) {
		t.Errorf("%s logs processors = %v, want %v", path, got, wantProcessors)
	}
	if got := testsupport.YAMLPath(pipeline, "exporters"); !reflect.DeepEqual(got, []any{"bigquery"}) {
		t.Errorf("%s logs exporters = %v, want [bigquery]", path, got)
	}
}

// The Compose smoke test starts the example with the loopback endpoint and
// auto_create overlays layered on by `--config=yaml:` arguments.
func TestComposeSmokeOverlayDecodesAndValidates(t *testing.T) {
	var compose struct {
		Services map[string]struct {
			Command []string `yaml:"command"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal([]byte(testsupport.ReadRepoText(t, ".github/compose-smoke.yml")), &compose); err != nil {
		t.Fatal(err)
	}
	command := compose.Services["otelcollector"].Command
	if !slices.Contains(command, "--config=/etc/otel/config.yml") {
		t.Fatalf("compose-smoke command = %v, want the bundled config first", command)
	}
	conf := confmap.NewFromStringMap(exampleCollectorConfig(t))
	overlays := 0
	for _, arg := range command {
		if document, ok := strings.CutPrefix(arg, "--config=yaml:"); ok {
			applyCollectorYAML(t, conf, document)
			overlays++
		}
	}
	if overlays == 0 {
		t.Fatalf("compose-smoke command = %v, want yaml: overlays", command)
	}
	cfg := decodeExporterConfig(t, "example config with the compose-smoke overlays", exporterBlock(t, conf, "bigquery"))
	if !cfg.Endpoint.Insecure || !cfg.Endpoint.WithoutAuthentication || cfg.Endpoint.URL == "" {
		t.Errorf("compose-smoke endpoint = %+v, want an insecure unauthenticated loopback endpoint", cfg.Endpoint)
	}
	if cfg.AutoCreate != (bigqueryexporter.AutoCreateConfig{}) {
		t.Errorf("compose-smoke auto_create = %+v, want everything off", cfg.AutoCreate)
	}
}

func cloudRunArgs(t *testing.T) []string {
	t.Helper()
	var svc struct {
		Spec struct {
			Template struct {
				Spec struct {
					Containers []struct {
						Args []string `yaml:"args"`
					} `yaml:"containers"`
				} `yaml:"spec"`
			} `yaml:"template"`
		} `yaml:"spec"`
	}
	if err := yaml.Unmarshal([]byte(testsupport.ReadRepoText(t, "deploy/cloudrun/service.yaml")), &svc); err != nil {
		t.Fatal(err)
	}
	containers := svc.Spec.Template.Spec.Containers
	if len(containers) != 1 {
		t.Fatalf("Cloud Run service has %d containers, want 1", len(containers))
	}
	return containers[0].Args
}

// The Cloud Run container starts the bundled config and turns off whatever
// would create resources, because the service account may only append rows.
// Every --set merges over the bundled config, so the bundled options that
// depend on the ones turned off must not leave the result invalid.
func TestCloudRunTemplateValid(t *testing.T) {
	args := cloudRunArgs(t)
	if !slices.Contains(args, "--config=/etc/otel/config.yml") {
		t.Fatalf("Cloud Run args = %v, want --config=/etc/otel/config.yml", args)
	}
	conf := confmap.NewFromStringMap(exampleCollectorConfig(t))
	for _, arg := range args {
		if strings.HasPrefix(arg, "--set=") {
			applyCollectorSet(t, conf, arg)
		}
	}
	cfg := decodeExporterConfig(t, "bundled config with the Cloud Run args", exporterBlock(t, conf, "bigquery"))
	if cfg.AutoCreate != (bigqueryexporter.AutoCreateConfig{}) {
		t.Errorf("Cloud Run auto_create = %+v, want every option off: the service account only appends rows", cfg.AutoCreate)
	}
}

// The header of the manifest lists --set overrides to add for the enterprise
// options. Applied together on top of the live args they must give a valid
// configuration, so an option cannot be documented that the manifest's own
// auto_create settings forbid.
func TestCloudRunDocumentedOverridesValidate(t *testing.T) {
	var documented []string
	for _, line := range strings.Split(testsupport.ReadRepoText(t, "deploy/cloudrun/service.yaml"), "\n") {
		comment, ok := strings.CutPrefix(strings.TrimSpace(line), "#")
		if !ok {
			continue
		}
		if arg := strings.TrimSpace(comment); strings.HasPrefix(arg, "--set=") {
			documented = append(documented, strings.TrimSpace(strings.TrimSuffix(arg, `\`)))
		}
	}
	if len(documented) == 0 {
		t.Fatal("deploy/cloudrun/service.yaml documents no --set overrides in its header")
	}
	conf := confmap.NewFromStringMap(exampleCollectorConfig(t))
	for _, arg := range append(cloudRunArgs(t), documented...) {
		if strings.HasPrefix(arg, "--set=") {
			applyCollectorSet(t, conf, arg)
		}
	}
	cfg := decodeExporterConfig(t, "bundled config with the Cloud Run args and every documented override", exporterBlock(t, conf, "bigquery"))
	if !cfg.Offload.Enabled || cfg.Offload.Bucket == "" || !cfg.Quarantine.Enabled || !cfg.Redaction.Enabled || cfg.KMSKeyName == "" {
		t.Errorf("the documented overrides did not enable offload, quarantine, redaction and CMEK: %+v", cfg)
	}
}

// helmFuncs are the template functions the chart's ConfigMap uses, with the
// semantics Helm gives them (toYaml from sigs.k8s.io/yaml, nindent and quote
// from sprig).
var helmFuncs = template.FuncMap{
	"toYaml": func(v any) (string, error) {
		var buf bytes.Buffer
		enc := yaml.NewEncoder(&buf)
		enc.SetIndent(2)
		if err := enc.Encode(v); err != nil {
			return "", err
		}
		if err := enc.Close(); err != nil {
			return "", err
		}
		return strings.TrimSuffix(buf.String(), "\n"), nil
	},
	"nindent": func(spaces int, text string) string {
		pad := strings.Repeat(" ", spaces)
		return "\n" + pad + strings.ReplaceAll(text, "\n", "\n"+pad)
	},
	"quote": func(v any) string {
		if v == nil {
			return ""
		}
		return fmt.Sprintf("%q", fmt.Sprint(v))
	},
	"hasKey": func(m map[string]any, key string) bool {
		_, ok := m[key]
		return ok
	},
	"fail": func(msg string) (string, error) {
		return "", errors.New(msg)
	},
	"int": func(v any) int {
		switch x := v.(type) {
		case nil:
			return 0
		case int:
			return x
		case int64:
			return int(x)
		case uint64:
			return int(x)
		case float64:
			return int(x)
		case bool:
			if x {
				return 1
			}
			return 0
		case string:
			if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
				return n
			}
			if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
				return int(f)
			}
			return 0
		default:
			n, _ := strconv.Atoi(fmt.Sprint(v))
			return n
		}
	},
	"contains": func(substr, str string) bool {
		return strings.Contains(str, substr)
	},
	"lower":      strings.ToLower,
	"upper":      strings.ToUpper,
	"trim":       strings.TrimSpace,
	"regexMatch": regexp.MatchString,
	"dict": func(kv ...any) map[string]any {
		m := make(map[string]any, len(kv)/2)
		for i := 0; i+1 < len(kv); i += 2 {
			m[fmt.Sprint(kv[i])] = kv[i+1]
		}
		return m
	},
	// Helm v3.4.1, the oldest release CI renders the chart with, is built
	// with Go 1.14, whose text/template evaluates every argument of and and
	// or before calling them; Go 1.18 made the builtins stop at the first
	// deciding argument. These replacements keep the older semantics, so a
	// nil guard that only holds because and short-circuits fails here as it
	// does on Helm v3.4.1.
	"and": func(arg0 any, args ...any) any {
		for _, arg := range args {
			if !helmTruth(arg0) {
				break
			}
			arg0 = arg
		}
		return arg0
	},
	"or": func(arg0 any, args ...any) any {
		for _, arg := range args {
			if helmTruth(arg0) {
				break
			}
			arg0 = arg
		}
		return arg0
	},
}

// helmTruth is text/template's truth: false, 0, nil, and empty values are
// false.
func helmTruth(v any) bool {
	truth, _ := template.IsTrue(v)
	return truth
}

const helmChartDir = "deploy/helm/bigquery-otel-collector"

// helmValues returns the chart's values.yaml merged with overrides. Helm reads
// values files through JSON, so every number there is a float64, while --set
// produces int64 and strings; overrides use those types.
func helmValues(t *testing.T, overrides map[string]any) map[string]any {
	t.Helper()
	values := testsupport.ParseYAMLMap(t, helmChartDir+"/values.yaml", testsupport.ReadRepoText(t, helmChartDir+"/values.yaml"))
	var floats func(v any) any
	floats = func(v any) any {
		switch x := v.(type) {
		case map[string]any:
			for k, e := range x {
				x[k] = floats(e)
			}
		case []any:
			for i, e := range x {
				x[i] = floats(e)
			}
		case int:
			return float64(x)
		}
		return v
	}
	floats(values)
	var merge func(dst, src map[string]any)
	merge = func(dst, src map[string]any) {
		for k, v := range src {
			if sub, ok := v.(map[string]any); ok {
				if existing, ok := dst[k].(map[string]any); ok {
					merge(existing, sub)
					continue
				}
			}
			dst[k] = v
		}
	}
	merge(values, overrides)
	return values
}

type helmLookupFunc func(apiVersion, kind, namespace, name string) map[string]any

// renderHelmTemplateWithValuesErr renders any named template under
// deploy/helm/bigquery-otel-collector/templates/ with a complete Values map,
// returning any template execution error (such as Helm `fail` guards).
func renderHelmTemplateWithValuesErr(t *testing.T, templateName string, values map[string]any) (string, error) {
	t.Helper()
	return renderHelmTemplateWithLookupErr(t, templateName, values, nil)
}

// renderHelmTemplateWithLookupErr renders a named Helm template alongside
// templates/_helpers.tpl with an optional `lookup` stub so tests can simulate
// live `helm upgrade` cluster state alongside offline `helm template` renders.
func renderHelmTemplateWithLookupErr(t *testing.T, templateName string, values map[string]any, lookupFn helmLookupFunc) (string, error) {
	t.Helper()
	funcMap := template.FuncMap{}
	for k, v := range helmFuncs {
		funcMap[k] = v
	}
	funcMap["default"] = func(def, val any) any {
		if val == nil || val == "" || val == false || val == 0 || val == int64(0) || val == float64(0) {
			return def
		}
		if m, ok := val.(map[string]any); ok && len(m) == 0 {
			return def
		}
		return val
	}
	funcMap["lookup"] = func(apiVersion, kind, namespace, name string) map[string]any {
		if lookupFn != nil {
			if res := lookupFn(apiVersion, kind, namespace, name); res != nil {
				return res
			}
		}
		return map[string]any{}
	}
	var tmpl *template.Template
	funcMap["include"] = func(name string, data any) (string, error) {
		if name == "bigquery-otel-collector.serviceAccountName" {
			return "bq-otel-sa", nil
		}
		if tmpl != nil && tmpl.Lookup(name) != nil {
			var buf bytes.Buffer
			if err := tmpl.ExecuteTemplate(&buf, name, data); err != nil {
				return "", err
			}
			return buf.String(), nil
		}
		return "", nil
	}
	funcMap["sha256sum"] = func(s string) string {
		return fmt.Sprintf("sha256-%d", len(s))
	}
	tmpl = template.New("_root").Option("missingkey=zero").Funcs(funcMap)
	if _, err := tmpl.New("_helpers.tpl").Parse(testsupport.ReadRepoText(t, helmChartDir+"/templates/_helpers.tpl")); err != nil {
		return "", fmt.Errorf("parsing the chart's _helpers.tpl template: %w", err)
	}
	if _, err := tmpl.New(templateName).Parse(testsupport.ReadRepoText(t, helmChartDir+"/templates/"+templateName)); err != nil {
		return "", fmt.Errorf("parsing the chart's %s template: %w", templateName, err)
	}
	var out bytes.Buffer
	data := map[string]any{
		"Release":  map[string]any{"Name": "bq-otel", "Namespace": "observability"},
		"Chart":    map[string]any{"AppVersion": "0.2.0"},
		"Template": map[string]any{"BasePath": helmChartDir + "/templates"},
		"Values":   values,
	}
	if err := tmpl.ExecuteTemplate(&out, templateName, data); err != nil {
		return "", err
	}
	return out.String(), nil
}

// renderHelmTemplateWithValues renders any named template under
// deploy/helm/bigquery-otel-collector/templates/ with a complete Values map.
func renderHelmTemplateWithValues(t *testing.T, templateName string, values map[string]any) string {
	t.Helper()
	rendered, err := renderHelmTemplateWithValuesErr(t, templateName, values)
	if err != nil {
		t.Fatalf("rendering the chart's %s template: %v", templateName, err)
	}
	return rendered
}

// renderHelmConfigMapWithValues renders the chart's ConfigMap template with a
// complete Values map and returns the rendered manifest.
func renderHelmConfigMapWithValues(t *testing.T, values map[string]any) string {
	t.Helper()
	return renderHelmTemplateWithValues(t, "configmap.yaml", values)
}

// renderHelmConfigMap renders the chart's ConfigMap template with the given
// value overrides and returns the rendered manifest.
func renderHelmConfigMap(t *testing.T, overrides map[string]any) string {
	t.Helper()
	return renderHelmConfigMapWithValues(t, helmValues(t, overrides))
}

func helmCollectorConfigFromManifest(t *testing.T, manifest string) map[string]any {
	t.Helper()
	var cm struct {
		Data map[string]string `yaml:"data"`
	}
	if err := yaml.Unmarshal([]byte(manifest), &cm); err != nil {
		t.Fatalf("the rendered ConfigMap is not valid YAML: %v\n%s", err, manifest)
	}
	raw, ok := cm.Data["config.yml"]
	if !ok {
		t.Fatalf("the rendered ConfigMap has no config.yml:\n%s", manifest)
	}
	return testsupport.ParseYAMLMap(t, "the rendered config.yml", expandDeployEnv(t, "the rendered config.yml", raw))
}

// helmCollectorConfigWithValues renders the chart with a complete Values map
// and returns the Collector configuration its ConfigMap embeds.
func helmCollectorConfigWithValues(t *testing.T, values map[string]any) map[string]any {
	t.Helper()
	return helmCollectorConfigFromManifest(t, renderHelmConfigMapWithValues(t, values))
}

// helmCollectorConfig renders the chart and returns the Collector
// configuration its ConfigMap embeds.
func helmCollectorConfig(t *testing.T, overrides map[string]any) map[string]any {
	t.Helper()
	return helmCollectorConfigFromManifest(t, renderHelmConfigMap(t, overrides))
}

// helmEnterpriseValues turns on every optional section of the chart, with
// values written the way --set and --set-string deliver them: counts as int64,
// a numeric label value as int64 and an all-digit bucket name as a string.
func helmEnterpriseValues(maskReplacement string) map[string]any {
	const key = "projects/my-project/locations/us/keyRings/otel/cryptoKeys/"
	signal := func(name string) map[string]any {
		granularity := "DAY"
		clustering := []any{"service_name", "metric_name", "metric_type"}
		searchCols := []any{"ALL COLUMNS"}
		analyzer := "NO_OP_ANALYZER"
		switch name {
		case "traces":
			granularity = "HOUR"
			clustering = []any{"service_name", "trace_id", "span_id", "name"}
			searchCols = []any{"trace_id", "span_id"}
		case "logs":
			granularity = "HOUR"
			clustering = []any{"service_name", "log_name", "severity_number", "trace_id"}
			searchCols = []any{"trace_id", "span_id", "body"}
			analyzer = "LOG_ANALYZER"
		}
		return map[string]any{
			"partitionGranularity":    granularity,
			"clustering":              clustering,
			"partitionExpirationDays": int64(90),
			"requirePartitionFilter":  true,
			"kmsKeyName":              key + name,
			"labels":                  map[string]any{"signal": name},
			"maxStaleness":            "15m",
			"searchIndex": map[string]any{
				"columns":  searchCols,
				"analyzer": analyzer,
			},
		}
	}
	logs := signal("logs")
	logs["synthesizeInsertID"] = false
	return map[string]any{
		"bigquery": map[string]any{
			"autoCreateDataset":        true,
			"autoCreateTables":         true,
			"autoCreateCompanionViews": true,
			"autoCreateSearchIndexes":  true,
			"kmsKeyName":               key + "default",
			"labels":                   map[string]any{"env": "prod", "cost-center": int64(1234)},
			"traces":                   signal("traces"),
			"logs":                     logs,
			"metrics":                  signal("metrics"),
		},
		"offload": map[string]any{
			"enabled":        true,
			"bucket":         "123456",
			"prefix":         "otel",
			"authorizer":     "my-project.us.otel-gcs",
			"minBytes":       int64(1048576),
			"maxObjectBytes": int64(67108864),
			"maxConcurrency": int64(4),
			"timeout":        "30s",
			"cacheSize":      int64(2048),
		},
		"quarantine": map[string]any{
			"enabled":                 true,
			"table":                   "otel_quarantine",
			"metadataOnly":            true,
			"maxRawPayloadBytes":      int64(1048576),
			"timeout":                 "5s",
			"partitionExpirationDays": int64(14),
			"requirePartitionFilter":  true,
			"kmsKeyName":              key + "quarantine",
			"labels":                  map[string]any{"signal": "quarantine"},
			"maxStaleness":            "30m",
		},
		"redaction": map[string]any{
			"enabled":              true,
			"blockedKeys":          []any{"x-custom-secret", "*.ssn"},
			"disableDefaultKeys":   true,
			"blockedValuePatterns": []any{`Bearer [A-Za-z0-9._-]+`, `\b\d{3}-\d{2}-\d{4}\b`},
			"maskReplacement":      maskReplacement,
			"redactLogBody":        true,
		},
		"write": map[string]any{
			"streamPoolSize": int64(4),
			"backpressure": map[string]any{
				"enabled": true,
			},
		},
	}
}

func TestHelmChartStructure(t *testing.T) {
	var chart struct {
		APIVersion  string `yaml:"apiVersion"`
		Name        string `yaml:"name"`
		Description string `yaml:"description"`
		Type        string `yaml:"type"`
		Version     string `yaml:"version"`
		AppVersion  string `yaml:"appVersion"`
	}
	if err := yaml.Unmarshal([]byte(testsupport.ReadRepoText(t, helmChartDir+"/Chart.yaml")), &chart); err != nil {
		t.Fatal(err)
	}
	if chart.APIVersion != "v2" || chart.Name != "bigquery-otel-collector" || chart.Type != "application" ||
		chart.Version == "" || chart.AppVersion == "" {
		t.Errorf("Chart.yaml = %+v, want a v2 application chart named bigquery-otel-collector with a version", chart)
	}
	for _, signal := range []string{"traces", "logs", "metrics"} {
		if !strings.Contains(chart.Description, signal) {
			t.Errorf("Chart.yaml description %q does not mention %s; the chart ships all three pipelines", chart.Description, signal)
		}
	}

	// A template that reads a value values.yaml does not define renders
	// "<no value>" rather than failing, so scan the default render for it.
	for name, overrides := range map[string]map[string]any{
		"defaults":   nil,
		"enterprise": helmEnterpriseValues("[REDACTED]"),
	} {
		if manifest := renderHelmConfigMap(t, overrides); strings.Contains(manifest, "<no value>") {
			t.Errorf("%s render has an undefined value:\n%s", name, manifest)
		}
	}
}

func TestHelmConfigMapDecodesAndValidates(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		doc := helmCollectorConfig(t, nil)
		conf := confmap.NewFromStringMap(doc)
		cfg := decodeExporterConfig(t, "default values", exporterBlock(t, conf, "bigquery"))
		if cfg.Metrics.Table != "otel_metrics" {
			t.Errorf("metrics.table = %q, want otel_metrics", cfg.Metrics.Table)
		}
		if cfg.Write.StreamPoolSize != 1 {
			t.Errorf("write.stream_pool_size = %d, want 1", cfg.Write.StreamPoolSize)
		}
		if !cfg.Logs.SynthesizeInsertID {
			t.Errorf("logs.synthesize_insert_id = %v, want true by default", cfg.Logs.SynthesizeInsertID)
		}
		for _, signal := range []string{"traces", "logs", "metrics"} {
			if got := testsupport.YAMLPath(doc, "service", "pipelines", signal, "exporters"); !reflect.DeepEqual(got, []any{"bigquery"}) {
				t.Errorf("%s pipeline exporters = %v, want [bigquery]", signal, got)
			}
		}
	})

	// Values a YAML parser reads as something other than a string, a list or a
	// mapping when written bare (a flow sequence, an alias, a tag, null, a
	// boolean, a number) must still reach the exporter as the string the
	// operator wrote.
	for _, mask := range []string{
		"[REDACTED]", "***", "*", "{redacted}", "&anchor", "!tag", "#hash", "@at", "%pct",
		"- dash", "key: value", "null", "true", "123", `"quoted"`, `back\slash`,
	} {
		t.Run("enterprise/mask="+mask, func(t *testing.T) {
			conf := confmap.NewFromStringMap(helmCollectorConfig(t, helmEnterpriseValues(mask)))
			cfg := decodeExporterConfig(t, "enterprise values", exporterBlock(t, conf, "bigquery"))
			if cfg.Redaction.MaskReplacement != mask {
				t.Errorf("redaction.mask_replacement = %q, want %q", cfg.Redaction.MaskReplacement, mask)
			}
			if cfg.Offload.Bucket != "123456" {
				t.Errorf("offload.bucket = %q, want the all-digit bucket name as a string", cfg.Offload.Bucket)
			}
			if got := cfg.Labels["cost-center"]; got != "1234" {
				t.Errorf("labels[cost-center] = %q, want %q: a numeric label value must stay a string", got, "1234")
			}
			if cfg.Traces.MaxStaleness != "15m" || cfg.Quarantine.MaxStaleness != "30m" {
				t.Errorf("max_staleness = %q (traces) and %q (quarantine), want 15m and 30m",
					cfg.Traces.MaxStaleness, cfg.Quarantine.MaxStaleness)
			}
			if cfg.KMSKeyName == "" || cfg.Logs.KMSKeyName == "" || cfg.Quarantine.KMSKeyName == "" {
				t.Errorf("kms_key_name did not reach the exporter: %q, %q, %q",
					cfg.KMSKeyName, cfg.Logs.KMSKeyName, cfg.Quarantine.KMSKeyName)
			}
			// The enterprise values enable companion views with a traces
			// partition filter and leave autoCreateAllowUnprunableViews unset,
			// as values written before that key existed do; they must keep
			// validating.
			if !cfg.AutoCreate.CompanionViews || !cfg.AutoCreate.SearchIndexes || cfg.AutoCreate.AllowUnprunableViews {
				t.Errorf("auto_create = %+v, want companion_views and search_indexes on and allow_unprunable_views off", cfg.AutoCreate)
			}
			if !cfg.Traces.RequirePartitionFilter {
				t.Errorf("traces.require_partition_filter = %v, want true", cfg.Traces.RequirePartitionFilter)
			}
			if !reflect.DeepEqual(cfg.Redaction.BlockedKeys, []string{"x-custom-secret", "*.ssn"}) ||
				len(cfg.Redaction.BlockedValuePatterns) != 2 {
				t.Errorf("redaction lists = %v and %v", cfg.Redaction.BlockedKeys, cfg.Redaction.BlockedValuePatterns)
			}
			if cfg.Write.StreamPoolSize != 4 {
				t.Errorf("write.stream_pool_size = %d, want 4", cfg.Write.StreamPoolSize)
			}
			if cfg.Logs.SynthesizeInsertID {
				t.Errorf("logs.synthesize_insert_id = %v, want false from enterprise values", cfg.Logs.SynthesizeInsertID)
			}
			if cfg.Logs.PartitionGranularity != "HOUR" || !slices.Equal(cfg.Logs.Clustering, []string{"service_name", "log_name", "severity_number", "trace_id"}) {
				t.Errorf("logs layout = (%q, %v), want HOUR and 4-column dedup clustering", cfg.Logs.PartitionGranularity, cfg.Logs.Clustering)
			}
			if cfg.Logs.SearchIndex.Analyzer != "LOG_ANALYZER" || !slices.Equal(cfg.Logs.SearchIndex.Columns, []string{"trace_id", "span_id", "body"}) {
				t.Errorf("logs search_index = %+v, want [trace_id span_id body] with LOG_ANALYZER", cfg.Logs.SearchIndex)
			}
		})
	}

	t.Run("traces requirePartitionFilter without companionViews", func(t *testing.T) {
		overrides := helmEnterpriseValues("[REDACTED]")
		bq := overrides["bigquery"].(map[string]any)
		bq["autoCreateCompanionViews"] = false
		bq["traces"].(map[string]any)["requirePartitionFilter"] = true
		conf := confmap.NewFromStringMap(helmCollectorConfig(t, overrides))
		cfg := decodeExporterConfig(t, "traces requirePartitionFilter", exporterBlock(t, conf, "bigquery"))
		if !cfg.Traces.RequirePartitionFilter || cfg.AutoCreate.CompanionViews {
			t.Errorf("decoded traces.require_partition_filter = %v, auto_create.companion_views = %v, want true and false",
				cfg.Traces.RequirePartitionFilter, cfg.AutoCreate.CompanionViews)
		}
	})

	// The chart renders auto_create.allow_unprunable_views only when
	// autoCreateAllowUnprunableViews is set, so the default render keeps the
	// exporter default.
	for _, allow := range []bool{false, true} {
		t.Run(fmt.Sprintf("autoCreateAllowUnprunableViews=%v", allow), func(t *testing.T) {
			overrides := helmEnterpriseValues("[REDACTED]")
			overrides["bigquery"].(map[string]any)["autoCreateAllowUnprunableViews"] = allow
			doc := helmCollectorConfig(t, overrides)
			rendered := testsupport.YAMLPath(doc, "exporters", "bigquery", "auto_create", "allow_unprunable_views")
			var want any // absent
			if allow {
				want = true
			}
			if rendered != want {
				t.Errorf("rendered auto_create.allow_unprunable_views = %#v, want %#v", rendered, want)
			}
			cfg := decodeExporterConfig(t, "autoCreateAllowUnprunableViews", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
			if cfg.AutoCreate.AllowUnprunableViews != allow || !cfg.AutoCreate.CompanionViews || !cfg.Traces.RequirePartitionFilter {
				t.Errorf("auto_create = %+v, traces.require_partition_filter = %v; want allow_unprunable_views %v with companion_views and a traces partition filter",
					cfg.AutoCreate, cfg.Traces.RequirePartitionFilter, allow)
			}
		})
	}
}

// An offload.cacheSize of 0 disables the cross-batch cache, whose exporter
// default is 4096, so it has to reach the exporter rather than be dropped as
// false; an explicit quarantine.partitionExpirationDays of 0 renders as
// written too. A values file delivers numbers as float64 and --set as int64.
// An unset, nil, or omitted value is still left to the exporter default.
func TestHelmConfigMapRendersZeroCacheSizeAndPartitionExpiration(t *testing.T) {
	defaults := bigqueryexporter.CreateDefaultConfig().(*bigqueryexporter.Config)
	defaultOffloadCacheSize := defaults.Offload.CacheSize
	defaultQuarantinePartitionExpiryDays := defaults.Quarantine.PartitionExpirationDays
	for _, tc := range []struct {
		name                  string
		omitKeys              bool
		cacheSize, expiration any
		// Rendered values, nil when the key is absent.
		renderedCacheSize, renderedExpiration any
		// Decoded onto the factory defaults.
		wantCacheSize, wantExpiration int
	}{
		{"zero from --set", false, int64(0), int64(0), 0, 0, 0, 0},
		{"zero from a values file", false, float64(0), float64(0), 0, 0, 0, 0},
		{"positive", false, int64(2048), int64(14), 2048, 14, 2048, 14},
		{"unset", false, nil, nil, nil, nil, defaultOffloadCacheSize, defaultQuarantinePartitionExpiryDays},
		{"empty", false, "", "", nil, nil, defaultOffloadCacheSize, defaultQuarantinePartitionExpiryDays},
		{"omitted", true, nil, nil, nil, nil, defaultOffloadCacheSize, defaultQuarantinePartitionExpiryDays},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var doc map[string]any
			if tc.omitKeys {
				values := helmValues(t, map[string]any{
					"offload":    map[string]any{"enabled": true, "bucket": "test-offload-bucket"},
					"quarantine": map[string]any{"enabled": true},
				})
				delete(values["offload"].(map[string]any), "cacheSize")
				delete(values["quarantine"].(map[string]any), "partitionExpirationDays")
				doc = helmCollectorConfigWithValues(t, values)
			} else {
				doc = helmCollectorConfig(t, map[string]any{
					"offload":    map[string]any{"enabled": true, "bucket": "test-offload-bucket", "cacheSize": tc.cacheSize},
					"quarantine": map[string]any{"enabled": true, "partitionExpirationDays": tc.expiration},
				})
			}
			if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "offload", "cache_size"); got != tc.renderedCacheSize {
				t.Errorf("rendered offload.cache_size = %#v, want %#v", got, tc.renderedCacheSize)
			}
			if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "quarantine", "partition_expiration_days"); got != tc.renderedExpiration {
				t.Errorf("rendered quarantine.partition_expiration_days = %#v, want %#v", got, tc.renderedExpiration)
			}
			cfg := decodeExporterConfig(t, tc.name, exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
			if cfg.Offload.CacheSize != tc.wantCacheSize || cfg.Quarantine.PartitionExpirationDays != tc.wantExpiration {
				t.Errorf("offload.cache_size = %d and quarantine.partition_expiration_days = %d, want %d and %d",
					cfg.Offload.CacheSize, cfg.Quarantine.PartitionExpirationDays, tc.wantCacheSize, tc.wantExpiration)
			}
			md, err := schema.QuarantineDestinationMetadataWithOptions(schema.DestinationOptions{
				PartitionExpirationDays: cfg.Quarantine.PartitionExpirationDays,
			})
			if err != nil {
				t.Fatalf("QuarantineDestinationMetadataWithOptions(%d) failed: %v", cfg.Quarantine.PartitionExpirationDays, err)
			}
			if want := time.Duration(tc.wantExpiration) * 24 * time.Hour; md.TimePartitioning.Expiration != want {
				t.Errorf("quarantine TimePartitioning.Expiration = %v, want %v", md.TimePartitioning.Expiration, want)
			}
		})
	}
}

// Helm v3.4.1 (Go 1.15 text/template) rejects `ne`/`eq` when comparing a
// numeric value against untyped nil (`incompatible types for comparison`).
// Walk the parsed template AST for every Helm template so any `eq ... nil` or
// `ne ... nil` regression fails immediately regardless of local Helm version.
func TestHelmConfigMapTemplateAvoidsTypedNilComparison(t *testing.T) {
	tmplDir := filepath.Join(testsupport.RepoRoot(t), helmChartDir, "templates")
	entries, err := os.ReadDir(tmplDir)
	if err != nil {
		t.Fatalf("reading Helm templates dir %s: %v", tmplDir, err)
	}
	funcMap := template.FuncMap{}
	for k, v := range helmFuncs {
		funcMap[k] = v
	}
	// Stub standard Helm/Sprig helpers used across non-ConfigMap templates so
	// every file parses with Go's text/template/parse.
	for _, extra := range []string{"include", "tpl", "required", "default", "empty", "coalesce", "dig", "sha256sum", "trunc", "trimSuffix", "fromYaml", "b64enc", "lookup", "regexReplaceAll", "replace", "lower", "upper"} {
		if _, ok := funcMap[extra]; !ok {
			funcMap[extra] = func(_ ...any) string { return "" }
		}
	}

	var checkNode func(file string, node parse.Node)
	checkNode = func(file string, node parse.Node) {
		if node == nil {
			return
		}
		switch n := node.(type) {
		case *parse.ListNode:
			if n == nil {
				return
			}
			for _, child := range n.Nodes {
				checkNode(file, child)
			}
		case *parse.ActionNode:
			checkNode(file, n.Pipe)
		case *parse.IfNode:
			checkNode(file, n.Pipe)
			checkNode(file, n.List)
			checkNode(file, n.ElseList)
		case *parse.RangeNode:
			checkNode(file, n.Pipe)
			checkNode(file, n.List)
			checkNode(file, n.ElseList)
		case *parse.WithNode:
			checkNode(file, n.Pipe)
			checkNode(file, n.List)
			checkNode(file, n.ElseList)
		case *parse.TemplateNode:
			if n != nil && n.Pipe != nil {
				checkNode(file, n.Pipe)
			}
		case *parse.ChainNode:
			if n != nil {
				checkNode(file, n.Node)
			}
		case *parse.PipeNode:
			if n == nil {
				return
			}
			for _, cmd := range n.Cmds {
				checkNode(file, cmd)
			}
		case *parse.CommandNode:
			if n == nil || len(n.Args) == 0 {
				return
			}
			if id, ok := n.Args[0].(*parse.IdentifierNode); ok && (id.Ident == "ne" || id.Ident == "eq") {
				for _, arg := range n.Args[1:] {
					if _, isNil := arg.(*parse.NilNode); isNil {
						t.Errorf("%s: comparison %q with untyped nil (`%s`) fails on Helm v3.4.1; use hasKey plus stringified printf comparison instead", file, id.Ident, n.String())
					}
				}
			}
			for _, arg := range n.Args {
				checkNode(file, arg)
			}
		}
	}

	var checked int
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || (!strings.HasSuffix(name, ".yaml") && !strings.HasSuffix(name, ".tpl")) {
			continue
		}
		path := filepath.Join(helmChartDir, "templates", name)
		raw := testsupport.ReadRepoText(t, path)
		tmpl, err := template.New(name).Funcs(funcMap).Parse(raw)
		if err != nil {
			t.Fatalf("parsing Helm template %s: %v", path, err)
		}
		checked++
		for _, sub := range tmpl.Templates() {
			if sub.Root != nil {
				checkNode(path, sub.Root)
			}
		}
	}
	if checked == 0 {
		t.Fatalf("no Helm templates found in %s", tmplDir)
	}
}

// helmUnexposedExporterKeys lists the exporter options the chart does not
// surface as values, with the reason. Every other option must reach the
// exporter's section of the rendered ConfigMap, and an option listed here must
// not have been exposed since: a new Config field forces a decision.
var helmUnexposedExporterKeys = map[string]string{
	"timeout": "the exporter default applies to the whole send",

	"credentials.file":                        "the pod authenticates with Workload Identity Federation, not a key file",
	"credentials.json":                        "the pod authenticates with Workload Identity Federation, not inline keys",
	"credentials.impersonate_service_account": "the pod authenticates as its own Workload Identity service account",
	"credentials.impersonate_delegates":       "the pod authenticates as its own Workload Identity service account",
	"credentials.quota_project":               "the default quota project of the service account applies",
	"credentials.universe_domain":             "the chart targets the public googleapis.com universe",

	"endpoint.url":                    "custom and emulator endpoints are test configuration, not a deployment option",
	"endpoint.admin_url":              "custom and emulator endpoints are test configuration, not a deployment option",
	"endpoint.insecure":               "custom and emulator endpoints are test configuration, not a deployment option",
	"endpoint.without_authentication": "custom and emulator endpoints are test configuration, not a deployment option",

	"write.max_request_bytes":                  "Storage Write API tuning keeps the exporter defaults",
	"write.max_row_bytes":                      "Storage Write API tuning keeps the exporter defaults",
	"write.max_inflight_requests":              "Storage Write API tuning keeps the exporter defaults",
	"write.max_inflight_bytes":                 "Storage Write API tuning keeps the exporter defaults",
	"write.enable_multiplexing":                "Storage Write API tuning keeps the exporter defaults",
	"write.connection_pool_size":               "Storage Write API tuning keeps the exporter defaults",
	"write.compression":                        "Storage Write API tuning keeps the exporter defaults",
	"write.keepalive.time":                     "Storage Write API tuning keeps the exporter defaults",
	"write.keepalive.timeout":                  "Storage Write API tuning keeps the exporter defaults",
	"write.keepalive.permit_without_stream":    "Storage Write API tuning keeps the exporter defaults",
	"write.backpressure.min_request_bytes":     "Storage Write API tuning keeps the exporter defaults",
	"write.backpressure.min_inflight_requests": "Storage Write API tuning keeps the exporter defaults",
	"write.backpressure.decrease_factor":       "Storage Write API tuning keeps the exporter defaults",
	"write.backpressure.recovery_interval":     "Storage Write API tuning keeps the exporter defaults",
	"write.backpressure.latency_threshold":     "Storage Write API tuning keeps the exporter defaults",

	"limits.max_attribute_count":     "structural limits keep the exporter defaults",
	"limits.max_event_count":         "structural limits keep the exporter defaults",
	"limits.max_link_count":          "structural limits keep the exporter defaults",
	"limits.max_nesting_depth":       "structural limits keep the exporter defaults",
	"limits.max_collection_size":     "structural limits keep the exporter defaults",
	"limits.max_attribute_key_bytes": "structural limits keep the exporter defaults",
	"limits.max_value_bytes":         "structural limits keep the exporter defaults",

	"logs.log_name_attribute":    "the exporter falls back to well-known attributes, then the service name",
	"logs.insert_id_attribute":   "the exporter falls back to well-known attributes, then the record fingerprint",
	"auto_create.companion_tvfs": "requires a post-v0.2.0 Collector image; Helm exposes it once Chart.yaml appVersion advances past 0.2.0",
}

func TestHelmChartExposesExporterOptions(t *testing.T) {
	overrides := helmEnterpriseValues("[REDACTED]")
	// Off by default and rendered only when set; the enterprise values leave
	// it unset, as values written before it existed do.
	overrides["bigquery"].(map[string]any)["autoCreateAllowUnprunableViews"] = true
	conf := confmap.NewFromStringMap(helmCollectorConfig(t, overrides))
	section := exporterBlock(t, conf, "bigquery")
	exposed := map[string]bool{}
	for _, key := range presentExporterKeys(section, exporterKeySet(), "") {
		exposed[key] = true
	}
	for _, key := range exporterConfigKeys() {
		reason, unexposed := helmUnexposedExporterKeys[key]
		switch {
		case !exposed[key] && !unexposed:
			t.Errorf("the chart renders no %q: expose it as a value or list it in helmUnexposedExporterKeys with the reason", key)
		case exposed[key] && unexposed:
			t.Errorf("the chart now renders %q but helmUnexposedExporterKeys still lists it (%s)", key, reason)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(helmUnexposedExporterKeys)) {
		if !slices.Contains(exporterConfigKeys(), key) {
			t.Errorf("helmUnexposedExporterKeys lists %q, which is not an exporter option", key)
		}
	}
}

// helmFreeformLabelMapKeys lists the exporter map[string]string options whose
// map entries are user-defined Google Cloud label keys rather than schema keys.
var helmFreeformLabelMapKeys = map[string]bool{
	"labels":            true,
	"traces.labels":     true,
	"logs.labels":       true,
	"metrics.labels":    true,
	"quarantine.labels": true,
}

// helmAppVersionExporterKeys records the complete set of dotted key paths
// accepted under exporters.bigquery by each released image version that
// Chart.yaml's appVersion pins. Updating Chart.yaml appVersion requires adding
// the corresponding image release's exporter key set here.
var helmAppVersionExporterKeys = func() map[string]map[string]bool {
	// Verified directly from v0.1.0 config.go plus Collector v0.164.0
	// exporterhelper.QueueBatchConfig and configretry.BackOffConfig.
	v010 := map[string]bool{
		"timeout":      true,
		"project":      true,
		"dataset":      true,
		"location":     true,
		"kms_key_name": true,
		"labels":       true,

		"traces.table":                     true,
		"traces.partition_expiration_days": true,
		"traces.require_partition_filter":  true,
		"traces.kms_key_name":              true,
		"traces.labels":                    true,
		"traces.max_staleness":             true,

		"logs.table":                     true,
		"logs.partition_expiration_days": true,
		"logs.require_partition_filter":  true,
		"logs.kms_key_name":              true,
		"logs.labels":                    true,
		"logs.max_staleness":             true,
		"logs.log_name_attribute":        true,
		"logs.insert_id_attribute":       true,

		"metrics.table":                     true,
		"metrics.partition_expiration_days": true,
		"metrics.require_partition_filter":  true,
		"metrics.kms_key_name":              true,
		"metrics.labels":                    true,
		"metrics.max_staleness":             true,

		"credentials.file":                        true,
		"credentials.json":                        true,
		"credentials.impersonate_service_account": true,
		"credentials.impersonate_delegates":       true,
		"credentials.quota_project":               true,
		"credentials.universe_domain":             true,

		"endpoint.url":                    true,
		"endpoint.admin_url":              true,
		"endpoint.insecure":               true,
		"endpoint.without_authentication": true,

		"auto_create.dataset":                true,
		"auto_create.tables":                 true,
		"auto_create.companion_views":        true,
		"auto_create.allow_unprunable_views": true,
		"auto_create.search_indexes":         true,

		"write.max_request_bytes":                  true,
		"write.max_row_bytes":                      true,
		"write.max_inflight_requests":              true,
		"write.max_inflight_bytes":                 true,
		"write.stream_pool_size":                   true,
		"write.enable_multiplexing":                true,
		"write.connection_pool_size":               true,
		"write.compression":                        true,
		"write.keepalive.time":                     true,
		"write.keepalive.timeout":                  true,
		"write.keepalive.permit_without_stream":    true,
		"write.backpressure.enabled":               true,
		"write.backpressure.min_request_bytes":     true,
		"write.backpressure.min_inflight_requests": true,
		"write.backpressure.decrease_factor":       true,
		"write.backpressure.recovery_interval":     true,
		"write.backpressure.latency_threshold":     true,

		"limits.max_attribute_count":     true,
		"limits.max_event_count":         true,
		"limits.max_link_count":          true,
		"limits.max_nesting_depth":       true,
		"limits.max_collection_size":     true,
		"limits.max_attribute_key_bytes": true,
		"limits.max_value_bytes":         true,

		"quarantine.enabled":                   true,
		"quarantine.table":                     true,
		"quarantine.partition_expiration_days": true,
		"quarantine.require_partition_filter":  true,
		"quarantine.kms_key_name":              true,
		"quarantine.labels":                    true,
		"quarantine.max_staleness":             true,
		"quarantine.metadata_only":             true,
		"quarantine.max_raw_payload_bytes":     true,
		"quarantine.timeout":                   true,

		"offload.enabled":          true,
		"offload.bucket":           true,
		"offload.prefix":           true,
		"offload.authorizer":       true,
		"offload.min_bytes":        true,
		"offload.max_object_bytes": true,
		"offload.max_concurrency":  true,
		"offload.cache_size":       true,
		"offload.timeout":          true,

		"redaction.enabled":                true,
		"redaction.blocked_keys":           true,
		"redaction.disable_default_keys":   true,
		"redaction.blocked_value_patterns": true,
		"redaction.mask_replacement":       true,
		"redaction.redact_log_body":        true,

		"sending_queue.enabled":                       true,
		"sending_queue.wait_for_result":               true,
		"sending_queue.sizer":                         true,
		"sending_queue.queue_size":                    true,
		"sending_queue.block_on_overflow":             true,
		"sending_queue.storage":                       true,
		"sending_queue.num_consumers":                 true,
		"sending_queue.batch.enabled":                 true,
		"sending_queue.batch.flush_timeout":           true,
		"sending_queue.batch.sizer":                   true,
		"sending_queue.batch.min_size":                true,
		"sending_queue.batch.max_size":                true,
		"sending_queue.batch.partition.metadata_keys": true,

		"retry_on_failure.enabled":              true,
		"retry_on_failure.initial_interval":     true,
		"retry_on_failure.randomization_factor": true,
		"retry_on_failure.multiplier":           true,
		"retry_on_failure.max_interval":         true,
		"retry_on_failure.max_elapsed_time":     true,
	}
	v020 := maps.Clone(v010)
	for _, key := range []string{
		"traces.partition_granularity",
		"traces.clustering",
		"traces.search_index.columns",
		"traces.search_index.analyzer",
		"logs.partition_granularity",
		"logs.clustering",
		"logs.synthesize_insert_id",
		"logs.search_index.columns",
		"logs.search_index.analyzer",
		"metrics.partition_granularity",
		"metrics.clustering",
		"metrics.search_index.columns",
		"metrics.search_index.analyzer",
	} {
		v020[key] = true
	}
	return map[string]map[string]bool{
		"0.1.0": v010,
		"0.2.0": v020,
	}
}()

// renderedExporterKeyPaths walks every nested map under exporters.bigquery and
// returns every leaf key path (stopping at free-form label maps, while still
// reporting empty nested maps so unknown empty blocks cannot slip past).
func renderedExporterKeyPaths(section map[string]any) []string {
	var paths []string
	var walk func(m map[string]any, prefix string)
	walk = func(m map[string]any, prefix string) {
		for key, value := range m {
			path := prefix + key
			if helmFreeformLabelMapKeys[path] {
				paths = append(paths, path)
				continue
			}
			if nested, ok := value.(map[string]any); ok {
				if len(nested) == 0 {
					paths = append(paths, path)
					continue
				}
				walk(nested, path+".")
				continue
			}
			paths = append(paths, path)
		}
	}
	walk(section, "")
	sort.Strings(paths)
	return paths
}

// pinnedImageSchemaVersion records the internal/schema.Version contract
// written by each released collector image version referenced in Helm
// (Chart.yaml appVersion / values.yaml image.tag) and Cloud Run
// (deploy/cloudrun/service.yaml).
var pinnedImageSchemaVersion = map[string]string{
	"0.1.0": "v0alpha2",
	"0.2.0": "v1.0.0",
}

func checkPinnedImageSchemaContract(
	imageTag, targetSchema string,
	schemaVersions map[string]string,
	deployDocs map[string]string,
) error {
	pinnedSchema, ok := schemaVersions[imageTag]
	if !ok {
		return fmt.Errorf(
			"pinned collector image tag %q has no entry in pinnedImageSchemaVersion; record the internal/schema.Version it writes",
			imageTag,
		)
	}
	if pinnedSchema == targetSchema {
		return nil
	}
	for _, path := range slices.Sorted(maps.Keys(deployDocs)) {
		content := deployDocs[path]
		normalized := strings.ReplaceAll(strings.ToLower(content), "-", " ")
		if !strings.Contains(content, pinnedSchema) ||
			!strings.Contains(content, targetSchema) ||
			!strings.Contains(content, imageTag) ||
			!strings.Contains(normalized, "same revision") ||
			!strings.Contains(normalized, "build") {
			return fmt.Errorf(
				"pinned image tag %q writes %s while repository/Terraform provisions %s, and %s does not explicitly document the %s vs %s skew and same-revision build requirement",
				imageTag, pinnedSchema, targetSchema, path, pinnedSchema, targetSchema,
			)
		}
	}
	return nil
}

func cloudRunImageTag(t *testing.T, serviceYAML string) string {
	t.Helper()
	var svc struct {
		Spec struct {
			Template struct {
				Spec struct {
					Containers []struct {
						Image string `yaml:"image"`
					} `yaml:"containers"`
				} `yaml:"spec"`
			} `yaml:"template"`
		} `yaml:"spec"`
	}
	if err := yaml.Unmarshal([]byte(serviceYAML), &svc); err != nil {
		t.Fatalf("parsing deploy/cloudrun/service.yaml: %v", err)
	}
	if len(svc.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("Cloud Run service has %d containers, want 1", len(svc.Spec.Template.Spec.Containers))
	}
	img := svc.Spec.Template.Spec.Containers[0].Image
	if img == "" {
		t.Fatal("deploy/cloudrun/service.yaml container image must not be empty")
	}
	lastSlash := strings.LastIndex(img, "/")
	tail := img[lastSlash+1:]
	_, tag, ok := strings.Cut(tail, ":")
	if !ok || tag == "" {
		t.Fatalf("deploy/cloudrun/service.yaml container image %q must carry an explicit tag", img)
	}
	return tag
}

func terraformSchemaLabels(t *testing.T, mainTF string) map[string]string {
	t.Helper()
	block := testsupport.FirstCapture(`(?s)otel_schema_labels\s*=\s*\{(.*?)\}`, mainTF)
	if block == "" {
		t.Fatal("deploy/terraform/main.tf does not define locals.otel_schema_labels")
	}
	re := regexp.MustCompile(`(?m)^\s*(otel_schema_[a-z]+)\s*=\s*"([^"]+)"`)
	matches := re.FindAllStringSubmatch(block, -1)
	if len(matches) == 0 {
		t.Fatalf("locals.otel_schema_labels in deploy/terraform/main.tf has no entries: %s", block)
	}
	labels := make(map[string]string, len(matches))
	for _, m := range matches {
		labels[m[1]] = m[2]
	}
	return labels
}

func checkExporterSectionMatchesAppVersion(appVersion string, section map[string]any) error {
	allowed, ok := helmAppVersionExporterKeys[appVersion]
	if !ok {
		return fmt.Errorf("Chart.yaml appVersion %q has no entry in helmAppVersionExporterKeys; record the exporter keys supported by %q", appVersion, appVersion)
	}
	rendered := renderedExporterKeyPaths(section)
	if len(rendered) == 0 {
		return fmt.Errorf("rendered exporters.bigquery section is empty")
	}
	var unsupported []string
	for _, key := range rendered {
		if !allowed[key] {
			unsupported = append(unsupported, key)
		}
	}
	if len(unsupported) > 0 {
		return fmt.Errorf("default Helm render contains exporter config key(s) %v not supported by pinned appVersion %q", unsupported, appVersion)
	}
	return nil
}

func TestHelmDefaultRenderMatchesChartAppVersion(t *testing.T) {
	var chart struct {
		AppVersion string `yaml:"appVersion"`
	}
	if err := yaml.Unmarshal([]byte(testsupport.ReadRepoText(t, helmChartDir+"/Chart.yaml")), &chart); err != nil {
		t.Fatalf("parsing Chart.yaml: %v", err)
	}
	if chart.AppVersion == "" {
		t.Fatal("Chart.yaml appVersion must not be empty")
	}

	values := testsupport.ParseYAMLMap(t, helmChartDir+"/values.yaml", testsupport.ReadRepoText(t, helmChartDir+"/values.yaml"))
	if tag, _ := testsupport.YAMLPath(values, "image", "tag").(string); tag != "" && tag != chart.AppVersion {
		t.Errorf("values.yaml image.tag = %q, want %q matching Chart.yaml appVersion", tag, chart.AppVersion)
	}

	// Cross-check versioned allowlists against docs/config-inventory.md so an
	// option introduced in a later release cannot slip into an earlier allowlist,
	// and verify the current appVersion allowlist covers every live inventory key.
	inventorySince := configInventorySinceByKey(t)
	for key := range helmAppVersionExporterKeys["0.1.0"] {
		if strings.HasPrefix(key, "sending_queue.") || strings.HasPrefix(key, "retry_on_failure.") {
			continue
		}
		since, ok := inventorySince[key]
		if !ok {
			t.Errorf("helmAppVersionExporterKeys[\"0.1.0\"] lists unknown exporter key %q", key)
			continue
		}
		if since != "v0.0.1" && since != "v0.1.0" {
			t.Errorf("helmAppVersionExporterKeys[\"0.1.0\"] lists %q (introduced in %s), which did not exist in v0.1.0", key, since)
		}
	}
	for key := range helmAppVersionExporterKeys["0.2.0"] {
		if strings.HasPrefix(key, "sending_queue.") || strings.HasPrefix(key, "retry_on_failure.") {
			continue
		}
		since, ok := inventorySince[key]
		if !ok {
			t.Errorf("helmAppVersionExporterKeys[\"0.2.0\"] lists unknown exporter key %q", key)
			continue
		}
		if since != "v0.0.1" && since != "v0.1.0" && since != "v0.2.0" {
			t.Errorf("helmAppVersionExporterKeys[\"0.2.0\"] lists %q (introduced in %s), which did not exist in v0.2.0", key, since)
		}
	}
	for key, since := range inventorySince {
		if key == "sending_queue" || key == "retry_on_failure" {
			continue
		}
		if since == "v0.0.1" || since == "v0.1.0" || since == "v0.2.0" {
			if !helmAppVersionExporterKeys["0.2.0"][key] {
				t.Errorf("docs/config-inventory.md key %q (since %s) is missing from helmAppVersionExporterKeys[\"0.2.0\"]", key, since)
			}
		}
	}

	doc := helmCollectorConfig(t, nil)
	section := exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery")
	if err := checkExporterSectionMatchesAppVersion(chart.AppVersion, section); err != nil {
		t.Fatal(err)
	}
	deployDocs := map[string]string{
		"deploy/README.md":             testsupport.ReadRepoText(t, "deploy/README.md"),
		helmChartDir + "/values.yaml":  testsupport.ReadRepoText(t, helmChartDir+"/values.yaml"),
		"deploy/cloudrun/service.yaml": testsupport.ReadRepoText(t, "deploy/cloudrun/service.yaml"),
	}
	if err := checkPinnedImageSchemaContract(chart.AppVersion, schema.Version, pinnedImageSchemaVersion, deployDocs); err != nil {
		t.Fatal(err)
	}
	if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "logs", "synthesize_insert_id"); got != nil {
		t.Errorf("default Helm render sets exporters.bigquery.logs.synthesize_insert_id = %#v, want omitted", got)
	}
	for _, signal := range []string{"traces", "logs", "metrics"} {
		for _, key := range []string{"partition_granularity", "clustering", "search_index"} {
			if got := testsupport.YAMLPath(doc, "exporters", "bigquery", signal, key); got != nil {
				t.Errorf("default Helm render sets exporters.bigquery.%s.%s = %#v, want omitted", signal, key, got)
			}
		}
	}
	cfg := decodeExporterConfig(t, "default values", section)
	if !cfg.Logs.SynthesizeInsertID {
		t.Errorf("default decoded Logs.SynthesizeInsertID = %v, want true", cfg.Logs.SynthesizeInsertID)
	}
	if cfg.Traces.PartitionGranularity != schema.PartitionGranularityHour {
		t.Errorf("default decoded Traces.PartitionGranularity = %q, want %q", cfg.Traces.PartitionGranularity, schema.PartitionGranularityHour)
	}
	if cfg.Logs.PartitionGranularity != schema.PartitionGranularityDay {
		t.Errorf("default decoded Logs.PartitionGranularity = %q, want %q", cfg.Logs.PartitionGranularity, schema.PartitionGranularityDay)
	}
	if cfg.Metrics.PartitionGranularity != schema.PartitionGranularityDay {
		t.Errorf("default decoded Metrics.PartitionGranularity = %q, want %q", cfg.Metrics.PartitionGranularity, schema.PartitionGranularityDay)
	}
	if cfg.Traces.SearchIndex.Analyzer != schema.SearchAnalyzerNoOp ||
		cfg.Logs.SearchIndex.Analyzer != schema.SearchAnalyzerNoOp ||
		cfg.Metrics.SearchIndex.Analyzer != schema.SearchAnalyzerNoOp {
		t.Errorf("default decoded search_index.analyzer = (%q, %q, %q), want %q",
			cfg.Traces.SearchIndex.Analyzer, cfg.Logs.SearchIndex.Analyzer, cfg.Metrics.SearchIndex.Analyzer, schema.SearchAnalyzerNoOp)
	}
	if len(cfg.Traces.Clustering) != 0 || len(cfg.Logs.Clustering) != 0 || len(cfg.Metrics.Clustering) != 0 {
		t.Errorf("default decoded clustering = (%v, %v, %v), want empty",
			cfg.Traces.Clustering, cfg.Logs.Clustering, cfg.Metrics.Clustering)
	}
	if len(cfg.Traces.SearchIndex.Columns) != 0 || len(cfg.Logs.SearchIndex.Columns) != 0 || len(cfg.Metrics.SearchIndex.Columns) != 0 {
		t.Errorf("default decoded search_index.columns = (%v, %v, %v), want empty",
			cfg.Traces.SearchIndex.Columns, cfg.Logs.SearchIndex.Columns, cfg.Metrics.SearchIndex.Columns)
	}

	t.Run("negative control rejects post-appVersion key in default render", func(t *testing.T) {
		mutated := helmCollectorConfig(t, nil)
		mutatedSection := exporterBlock(t, confmap.NewFromStringMap(mutated), "bigquery")
		logsMap, ok := mutatedSection["logs"].(map[string]any)
		if !ok {
			t.Fatalf("exporters.bigquery.logs is %T, want map[string]any", mutatedSection["logs"])
		}
		logsMap["synthesize_insert_id"] = true
		err := checkExporterSectionMatchesAppVersion("0.1.0", mutatedSection)
		if err == nil || !strings.Contains(err.Error(), "logs.synthesize_insert_id") {
			t.Fatalf("checkExporterSectionMatchesAppVersion(0.1.0) with injected logs.synthesize_insert_id = %v, want error naming logs.synthesize_insert_id", err)
		}

		tracesMap, ok := mutatedSection["traces"].(map[string]any)
		if !ok {
			t.Fatalf("exporters.bigquery.traces is %T, want map[string]any", mutatedSection["traces"])
		}
		tracesMap["partition_granularity"] = "HOUR"
		logsMap["search_index"] = map[string]any{"analyzer": "LOG_ANALYZER"}
		err = checkExporterSectionMatchesAppVersion("0.1.0", mutatedSection)
		if err == nil || !strings.Contains(err.Error(), "traces.partition_granularity") || !strings.Contains(err.Error(), "logs.search_index.analyzer") {
			t.Fatalf("checkExporterSectionMatchesAppVersion(0.1.0) with injected layout/search keys = %v, want error naming traces.partition_granularity and logs.search_index.analyzer", err)
		}

		tracesMap["future_option"] = true
		err = checkExporterSectionMatchesAppVersion(chart.AppVersion, mutatedSection)
		if err == nil || !strings.Contains(err.Error(), "traces.future_option") {
			t.Fatalf("checkExporterSectionMatchesAppVersion(%q) with injected traces.future_option = %v, want error naming traces.future_option", chart.AppVersion, err)
		}
	})

	t.Run("negative control rejects unknown nested and unrecorded appVersion", func(t *testing.T) {
		mutated := helmCollectorConfig(t, nil)
		mutatedSection := exporterBlock(t, confmap.NewFromStringMap(mutated), "bigquery")
		mutatedSection["schema"] = map[string]any{}
		if err := checkExporterSectionMatchesAppVersion(chart.AppVersion, mutatedSection); err == nil || !strings.Contains(err.Error(), "schema") {
			t.Fatalf("checkExporterSectionMatchesAppVersion with empty unknown block = %v, want error naming schema", err)
		}
		if err := checkExporterSectionMatchesAppVersion("0.0.0-unlisted", section); err == nil {
			t.Fatal("checkExporterSectionMatchesAppVersion with unlisted appVersion succeeded, want error")
		}
	})
}

func TestPinnedImageSchemaMatchesRepoOrDocumentedSkew(t *testing.T) {
	var chart struct {
		AppVersion string `yaml:"appVersion"`
	}
	if err := yaml.Unmarshal([]byte(testsupport.ReadRepoText(t, helmChartDir+"/Chart.yaml")), &chart); err != nil {
		t.Fatalf("parsing Chart.yaml: %v", err)
	}
	values := testsupport.ParseYAMLMap(t, helmChartDir+"/values.yaml", testsupport.ReadRepoText(t, helmChartDir+"/values.yaml"))
	valuesTag, _ := testsupport.YAMLPath(values, "image", "tag").(string)
	if valuesTag == "" {
		t.Fatal("values.yaml image.tag must not be empty")
	}
	serviceYAML := testsupport.ReadRepoText(t, "deploy/cloudrun/service.yaml")
	cloudRunTag := cloudRunImageTag(t, serviceYAML)

	// Terraform provisioned schema labels must match schema.DefaultContract (schema.Version).
	tfLabels := terraformSchemaLabels(t, testsupport.ReadRepoText(t, "deploy/terraform/main.tf"))
	wantLabels := schema.ContractLabels(schema.DefaultContract)
	if !maps.Equal(tfLabels, wantLabels) {
		t.Fatalf("deploy/terraform/main.tf otel_schema_labels = %v, want %v matching %s", tfLabels, wantLabels, schema.Version)
	}

	deployDocs := map[string]string{
		"deploy/README.md":             testsupport.ReadRepoText(t, "deploy/README.md"),
		helmChartDir + "/values.yaml":  testsupport.ReadRepoText(t, helmChartDir+"/values.yaml"),
		"deploy/cloudrun/service.yaml": serviceYAML,
	}

	for name, tag := range map[string]string{
		"Chart.yaml appVersion": chart.AppVersion,
		"values.yaml image.tag": valuesTag,
		"Cloud Run image tag":   cloudRunTag,
	} {
		t.Run("live/"+name, func(t *testing.T) {
			if err := checkPinnedImageSchemaContract(tag, schema.Version, pinnedImageSchemaVersion, deployDocs); err != nil {
				t.Fatal(err)
			}
		})
	}

	t.Run("negative control rejects unlisted pinned image version", func(t *testing.T) {
		err := checkPinnedImageSchemaContract("0.0.0-unlisted", schema.Version, pinnedImageSchemaVersion, deployDocs)
		if err == nil || !strings.Contains(err.Error(), "pinnedImageSchemaVersion") {
			t.Fatalf("err = %v, want error naming pinnedImageSchemaVersion", err)
		}
	})

	t.Run("negative control rejects undocumented schema skew in any deploy doc", func(t *testing.T) {
		skewNotice := "0.1.0 image writes v0alpha2 against v1.0.0 tables; build from the same revision"
		skewDocs := map[string]string{
			"deploy/README.md":             skewNotice,
			helmChartDir + "/values.yaml":  skewNotice,
			"deploy/cloudrun/service.yaml": skewNotice,
		}
		if err := checkPinnedImageSchemaContract("0.1.0", schema.Version, pinnedImageSchemaVersion, skewDocs); err != nil {
			t.Fatalf("explicitly documented skew fixture failed: %v", err)
		}
		for path := range skewDocs {
			t.Run(path, func(t *testing.T) {
				incomplete := maps.Clone(skewDocs)
				incomplete[path] = "# no schema skew notice here"
				err := checkPinnedImageSchemaContract("0.1.0", schema.Version, pinnedImageSchemaVersion, incomplete)
				if err == nil || !strings.Contains(err.Error(), path) {
					t.Fatalf("err = %v, want error naming %s", err, path)
				}
			})
		}
	})

	t.Run("positive control accepts matching pinned schema without skew notice", func(t *testing.T) {
		matchingMap := maps.Clone(pinnedImageSchemaVersion)
		matchingMap["0.2.0-matching"] = schema.Version
		emptyDocs := map[string]string{
			"deploy/README.md":             "",
			helmChartDir + "/values.yaml":  "",
			"deploy/cloudrun/service.yaml": "",
		}
		if err := checkPinnedImageSchemaContract("0.2.0-matching", schema.Version, matchingMap, emptyDocs); err != nil {
			t.Fatalf("unexpected error for matching schema version: %v", err)
		}
	})
}

func TestHelmConfigMapSynthesizeInsertID(t *testing.T) {
	for _, tc := range []struct {
		name     string
		omitKey  bool
		value    any
		rendered any
		want     bool
	}{
		{name: "default values true", omitKey: false, value: true, rendered: nil, want: true},
		{name: "explicit string true", omitKey: false, value: "true", rendered: nil, want: true},
		{name: "explicit uppercase TRUE", omitKey: false, value: "TRUE", rendered: nil, want: true},
		{name: "null value", omitKey: false, value: nil, rendered: nil, want: true},
		{name: "empty string", omitKey: false, value: "", rendered: nil, want: true},
		{name: "omitted key", omitKey: true, value: nil, rendered: nil, want: true},
		{name: "explicit bool false", omitKey: false, value: false, rendered: false, want: false},
		{name: "explicit string false", omitKey: false, value: "false", rendered: false, want: false},
		{name: "explicit uppercase FALSE", omitKey: false, value: "FALSE", rendered: false, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var doc map[string]any
			if tc.omitKey {
				values := helmValues(t, nil)
				delete(values["bigquery"].(map[string]any)["logs"].(map[string]any), "synthesizeInsertID")
				doc = helmCollectorConfigWithValues(t, values)
			} else {
				doc = helmCollectorConfig(t, map[string]any{
					"bigquery": map[string]any{
						"logs": map[string]any{"synthesizeInsertID": tc.value},
					},
				})
			}
			if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "logs", "synthesize_insert_id"); got != tc.rendered {
				t.Errorf("rendered logs.synthesize_insert_id = %#v, want %#v", got, tc.rendered)
			}
			cfg := decodeExporterConfig(t, tc.name, exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
			if cfg.Logs.SynthesizeInsertID != tc.want {
				t.Errorf("decoded Logs.SynthesizeInsertID = %v, want %v", cfg.Logs.SynthesizeInsertID, tc.want)
			}
		})
	}
}

func validateSafeHPAScalingManifest(manifest string) error {
	var doc map[string]any
	if err := yaml.Unmarshal([]byte(manifest), &doc); err != nil {
		return fmt.Errorf("HPA manifest is not valid YAML: %w", err)
	}
	if len(doc) == 0 {
		return errors.New("HPA manifest is empty")
	}
	if got := doc["apiVersion"]; got != "autoscaling/v2" {
		return fmt.Errorf("HPA apiVersion = %v, want autoscaling/v2", got)
	}
	if got := doc["kind"]; got != "HorizontalPodAutoscaler" {
		return fmt.Errorf("HPA kind = %v, want HorizontalPodAutoscaler", got)
	}
	spec, _ := doc["spec"].(map[string]any)
	if spec == nil {
		return errors.New("HPA manifest missing spec")
	}
	maxRep, ok := spec["maxReplicas"]
	if !ok {
		return errors.New("HPA spec missing hard maxReplicas cap")
	}
	if n, ok := maxRep.(int); !ok || n <= 0 {
		return fmt.Errorf("HPA maxReplicas = %#v, want positive int cap", maxRep)
	}
	metrics, _ := spec["metrics"].([]any)
	if len(metrics) == 0 {
		return errors.New("HPA spec.metrics must define at least one safe scaling metric")
	}
	for _, item := range metrics {
		m, _ := item.(map[string]any)
		for _, sectionKey := range []string{"pods", "object", "external"} {
			if sec, ok := m[sectionKey].(map[string]any); ok {
				if metricMeta, ok := sec["metric"].(map[string]any); ok {
					name := fmt.Sprint(metricMeta["name"])
					if strings.Contains(strings.ToLower(name), "backpressure") {
						return fmt.Errorf("forbidden HPA scaling metric %q: scaling on BigQuery adaptive backpressure metrics adds writers against a congested/quota-exhausted destination", name)
					}
				}
			}
		}
	}
	return nil
}

func validateSafeAutoscalingValues(values map[string]any) error {
	raw, err := yaml.Marshal(values["autoscaling"])
	if err != nil {
		return fmt.Errorf("marshaling autoscaling values: %w", err)
	}
	if strings.Contains(strings.ToLower(string(raw)), "backpressure") {
		return errors.New("autoscaling values must never reference backpressure metrics for scaling")
	}
	return nil
}

func TestHelmAutoscalingAndPersistenceTemplates(t *testing.T) {
	// Default values keep autoscaling and persistence disabled.
	defaultValues := helmValues(t, nil)
	if got := strings.TrimSpace(renderHelmTemplateWithValues(t, "hpa.yaml", defaultValues)); got != "" {
		t.Errorf("default hpa.yaml should render empty when autoscaling.enabled is false, got:\n%s", got)
	}
	if got := strings.TrimSpace(renderHelmTemplateWithValues(t, "pvc.yaml", defaultValues)); got != "" {
		t.Errorf("default pvc.yaml should render empty when persistence.enabled is false, got:\n%s", got)
	}
	defaultDeploy := testsupport.ParseYAMLMap(t, "default deployment.yaml", renderHelmTemplateWithValues(t, "deployment.yaml", defaultValues))
	if got := defaultDeploy["kind"]; got != "Deployment" {
		t.Errorf("default deployment.yaml kind = %v, want Deployment", got)
	}

	// autoscaling.enabled: true renders a valid autoscaling/v2 HPA targeting Deployment (or StatefulSet).
	hpaValues := helmValues(t, map[string]any{
		"autoscaling": map[string]any{
			"enabled": true,
		},
	})
	hpaManifest := renderHelmTemplateWithValues(t, "hpa.yaml", hpaValues)
	if strings.Contains(hpaManifest, "<no value>") {
		t.Fatalf("hpa.yaml has undefined value:\n%s", hpaManifest)
	}
	if err := validateSafeHPAScalingManifest(hpaManifest); err != nil {
		t.Fatalf("autoscaling.enabled=true failed HPA validation: %v\n%s", err, hpaManifest)
	}
	hpaDoc := testsupport.ParseYAMLMap(t, "rendered hpa.yaml", hpaManifest)
	if got := testsupport.YAMLPath(hpaDoc, "spec", "scaleTargetRef", "kind"); got != "Deployment" {
		t.Errorf("hpa scaleTargetRef.kind = %v, want Deployment", got)
	}

	// persistence.enabled: true renders a standalone PVC and mounts it in Deployment.
	pvcValues := helmValues(t, map[string]any{
		"persistence": map[string]any{
			"enabled": true,
		},
	})
	pvcManifest := renderHelmTemplateWithValues(t, "pvc.yaml", pvcValues)
	if strings.Contains(pvcManifest, "<no value>") {
		t.Fatalf("pvc.yaml has undefined value:\n%s", pvcManifest)
	}
	pvcDoc := testsupport.ParseYAMLMap(t, "rendered pvc.yaml", pvcManifest)
	if pvcDoc["apiVersion"] != "v1" || pvcDoc["kind"] != "PersistentVolumeClaim" {
		t.Errorf("pvc.yaml apiVersion/kind = %v/%v, want v1/PersistentVolumeClaim", pvcDoc["apiVersion"], pvcDoc["kind"])
	}
	if got := testsupport.YAMLPath(pvcDoc, "spec", "resources", "requests", "storage"); got != "20Gi" {
		t.Errorf("pvc.yaml storage request = %v, want 20Gi", got)
	}
	pvcCM := helmCollectorConfigWithValues(t, pvcValues)
	if got := testsupport.YAMLPath(pvcCM, "exporters", "bigquery", "sending_queue", "storage"); got != "file_storage" {
		t.Errorf("persistence.enabled=true sending_queue.storage = %v, want file_storage", got)
	}
}

func TestHelmHighVolumeLogsValuesPreset(t *testing.T) {
	preset := testsupport.ParseYAMLMap(t, helmChartDir+"/values-high-volume-logs.yaml", testsupport.ReadRepoText(t, helmChartDir+"/values-high-volume-logs.yaml"))
	merged := helmValues(t, preset)

	for _, tmpl := range []string{"configmap.yaml", "deployment.yaml", "hpa.yaml", "pvc.yaml"} {
		rendered := renderHelmTemplateWithValues(t, tmpl, merged)
		if strings.Contains(rendered, "<no value>") {
			t.Errorf("%s with values-high-volume-logs.yaml contains <no value>:\n%s", tmpl, rendered)
		}
	}

	doc := helmCollectorConfigWithValues(t, merged)
	cfg := decodeExporterConfig(t, "values-high-volume-logs.yaml", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
	if cfg.Write.StreamPoolSize != 8 {
		t.Errorf("write.stream_pool_size = %d, want 8", cfg.Write.StreamPoolSize)
	}
	if !cfg.Write.Backpressure.Enabled {
		t.Errorf("write.backpressure.enabled = false, want true")
	}
	if !cfg.QueueSettings.HasValue() || !cfg.QueueSettings.Get().Batch.HasValue() {
		t.Fatalf("sending_queue.batch must be explicitly enabled in values-high-volume-logs.yaml")
	}
	q := cfg.QueueSettings.Get()
	if got := q.Sizer.String(); got != "requests" {
		t.Errorf("sending_queue.sizer = %q, want \"requests\"", got)
	}
	if q.QueueSize != 10000 {
		t.Errorf("sending_queue.queue_size = %d, want 10000", q.QueueSize)
	}
	if q.NumConsumers != 8 {
		t.Errorf("sending_queue.num_consumers = %d, want 8", q.NumConsumers)
	}
	if got := q.Batch.Get().Sizer.String(); got != "items" {
		t.Errorf("sending_queue.batch.sizer = %q, want \"items\"", got)
	}
	if q.Batch.Get().MinSize != 0 {
		t.Errorf("sending_queue.batch.min_size = %d, want 0", q.Batch.Get().MinSize)
	}
	if q.Batch.Get().MaxSize != 0 {
		t.Errorf("sending_queue.batch.max_size = %d, want 0", q.Batch.Get().MaxSize)
	}
	if got := testsupport.YAMLPath(merged, "autoscaling", "queueDepthMetric", "targetAverageValue"); got != "500" {
		t.Errorf("autoscaling.queueDepthMetric.targetAverageValue = %v, want \"500\" (in requests, matching sendingQueue.sizer)", got)
	}
	if cfg.BackOffConfig.MaxElapsedTime != 900*time.Second {
		t.Errorf("retry_on_failure.max_elapsed_time = %v, want 900s", cfg.BackOffConfig.MaxElapsedTime)
	}
	if !cfg.Logs.RequirePartitionFilter {
		t.Errorf("logs.require_partition_filter = false, want true")
	}

	// StatefulSet per-pod PVCs should be active (not single Deployment PVC).
	deployDoc := testsupport.ParseYAMLMap(t, "high-volume deployment.yaml", renderHelmTemplateWithValues(t, "deployment.yaml", merged))
	if deployDoc["kind"] != "StatefulSet" {
		t.Errorf("high-volume deployment.yaml kind = %v, want StatefulSet", deployDoc["kind"])
	}
	if pvc := strings.TrimSpace(renderHelmTemplateWithValues(t, "pvc.yaml", merged)); pvc != "" {
		t.Errorf("high-volume preset uses StatefulSet volumeClaimTemplates, expected empty pvc.yaml, got:\n%s", pvc)
	}

	hpaManifest := renderHelmTemplateWithValues(t, "hpa.yaml", merged)
	if err := validateSafeHPAScalingManifest(hpaManifest); err != nil {
		t.Fatalf("high-volume HPA invalid: %v\n%s", err, hpaManifest)
	}
	hpaDoc := testsupport.ParseYAMLMap(t, "high-volume hpa.yaml", hpaManifest)
	if got := testsupport.YAMLPath(hpaDoc, "spec", "scaleTargetRef", "kind"); got != "StatefulSet" {
		t.Errorf("high-volume hpa scaleTargetRef.kind = %v, want StatefulSet", got)
	}
}

// Guard test (ADR-19): hpa.yaml and values-high-volume-logs.yaml
// must NEVER reference otelcol_exporter_bigquery_backpressure_level as a
// scaling metric.
func TestHelmHPANeverScalesOnBackpressureLevel(t *testing.T) {
	hpaSrc := testsupport.ReadRepoText(t, helmChartDir+"/templates/hpa.yaml")
	hvRaw := testsupport.ReadRepoText(t, helmChartDir+"/values-high-volume-logs.yaml")
	for name, text := range map[string]string{
		"templates/hpa.yaml":           hpaSrc,
		"values-high-volume-logs.yaml": hvRaw,
	} {
		if strings.Contains(text, "otelcol_exporter_bigquery_backpressure_level") {
			t.Errorf("%s must not reference otelcol_exporter_bigquery_backpressure_level", name)
		}
	}

	hvValues := testsupport.ParseYAMLMap(t, helmChartDir+"/values-high-volume-logs.yaml", hvRaw)
	if err := validateSafeAutoscalingValues(hvValues); err != nil {
		t.Fatalf("values-high-volume-logs.yaml failed autoscaling safety check: %v", err)
	}

	// Negative control: injecting otelcol_exporter_bigquery_backpressure_level
	// into an HPA manifest or autoscaling values must fail validation.
	brokenHPA := `apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: bq-otel
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: bq-otel
  minReplicas: 2
  maxReplicas: 10
  metrics:
    - type: Pods
      pods:
        metric:
          name: otelcol_exporter_bigquery_backpressure_level
        target:
          type: AverageValue
          averageValue: "0.5"
`
	if err := validateSafeHPAScalingManifest(brokenHPA); err == nil {
		t.Fatal("negative control failed: validateSafeHPAScalingManifest accepted otelcol_exporter_bigquery_backpressure_level")
	}
	brokenValues := map[string]any{
		"autoscaling": map[string]any{
			"enabled": true,
			"queueDepthMetric": map[string]any{
				"enabled": true,
				"name":    "otelcol_exporter_bigquery_backpressure_level",
			},
		},
	}
	if err := validateSafeAutoscalingValues(brokenValues); err == nil {
		t.Fatal("negative control failed: validateSafeAutoscalingValues accepted otelcol_exporter_bigquery_backpressure_level")
	}
}

func exportIdenticalLogsAndCountDistinctInsertIDs(t *testing.T, cfg *bigqueryexporter.Config, count int) (totalRows int, distinctIDs int) {
	t.Helper()
	srv := bqfake.NewServer(t)

	cfgCopy := *cfg
	configureFakeLogsEndpoint(&cfgCopy, srv)
	if cfgCopy.TimeoutSettings.Timeout < 30*time.Second {
		cfgCopy.TimeoutSettings.Timeout = 30 * time.Second
	}
	if cfgCopy.QueueSettings.HasValue() {
		q := *cfgCopy.QueueSettings.Get()
		// Exercise exporterhelper's real QueueBatch + partitionBatcher without
		// requiring an external file_storage host extension in-process.
		q.StorageID = configoptional.None[configstorage.ID]()
		cfgCopy.QueueSettings.GetOrInsertDefault()
		*cfgCopy.QueueSettings.Get() = q
	}

	ctx := context.Background()
	exp, err := bigqueryexporter.CreateLogsExporter(ctx, exportertest.NewNopSettings(metadata.Type), &cfgCopy)
	if err != nil {
		t.Fatalf("CreateLogsExporter: %v", err)
	}
	if err := exp.Start(ctx, componenttest.NewNopHost()); err != nil {
		t.Fatalf("LogsExporter.Start: %v", err)
	}

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", "edge-proxy")
	sl := rl.ScopeLogs().AppendEmpty()
	sl.Scope().SetName("envoy.access")
	ts := pcommon.NewTimestampFromTime(time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC))
	for range count {
		lr := sl.LogRecords().AppendEmpty()
		lr.SetTimestamp(ts)
		lr.SetSeverityNumber(plog.SeverityNumberInfo)
		lr.SetSeverityText("INFO")
		lr.Body().SetStr("GET /healthz 200")
		lr.Attributes().PutInt("http.response.status_code", 200)
	}

	if err := exp.ConsumeLogs(ctx, ld); err != nil {
		t.Fatalf("ConsumeLogs(%d): %v", count, err)
	}
	if err := exp.Shutdown(ctx); err != nil {
		t.Fatalf("LogsExporter.Shutdown: %v", err)
	}

	rows := srv.Rows("otel_logs")
	distinct := make(map[string]struct{}, len(rows))
	for i, row := range rows {
		id, _ := row["insert_id"].(string)
		if !strings.HasPrefix(id, schema.InsertIDPrefixV1) {
			t.Fatalf("row %d insert_id = %q, want %q prefix", i, id, schema.InsertIDPrefixV1)
		}
		distinct[id] = struct{}{}
	}
	return len(rows), len(distinct)
}

func TestHelmHighVolumeLogsSynthesizes6000DistinctInsertIDs(t *testing.T) {
	preset := testsupport.ParseYAMLMap(t, helmChartDir+"/values-high-volume-logs.yaml", testsupport.ReadRepoText(t, helmChartDir+"/values-high-volume-logs.yaml"))
	merged := helmValues(t, preset)
	doc := helmCollectorConfigWithValues(t, merged)
	cfg := decodeExporterConfig(t, "values-high-volume-logs.yaml", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))

	if !cfg.Logs.SynthesizeInsertID {
		t.Fatalf("values-high-volume-logs.yaml logs.synthesize_insert_id = false, want true")
	}
	if !cfg.QueueSettings.HasValue() || !cfg.QueueSettings.Get().Batch.HasValue() {
		t.Fatalf("values-high-volume-logs.yaml must enable sending_queue.batch")
	}
	if got := cfg.QueueSettings.Get().Batch.Get().MaxSize; got != 0 {
		t.Fatalf("values-high-volume-logs.yaml sending_queue.batch.max_size = %d, want 0 (unbounded pre-transform batching so intra-batch ordinals are not split)", got)
	}

	totalRows, distinctIDs := exportIdenticalLogsAndCountDistinctInsertIDs(t, cfg, 6000)
	if totalRows != 6000 || distinctIDs != 6000 {
		t.Fatalf("values-high-volume-logs.yaml exported %d rows with %d distinct insert_ids for 6000 identical logs, want 6000 rows and 6000 distinct insert_ids", totalRows, distinctIDs)
	}

	// Negative control 1: confirm that pre-transform max_size=4000 really
	// collapses 6,000 identical logs to 4,000 distinct insert_ids.
	brokenCfg := decodeExporterConfig(t, "values-high-volume-logs.yaml", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
	brokenCfg.QueueSettings.Get().Batch.Get().MaxSize = 4000
	brokenTotal, brokenDistinct := exportIdenticalLogsAndCountDistinctInsertIDs(t, brokenCfg, 6000)
	if brokenTotal != 6000 || brokenDistinct != 4000 {
		t.Fatalf("negative control mismatch: max_size=4000 produced (%d rows, %d distinct IDs), want (6000, 4000)", brokenTotal, brokenDistinct)
	}

	// Negative control 2: Helm ConfigMap template must reject
	// sendingQueue.batch.maxSize > 0 while bigquery.logs.synthesizeInsertID is enabled,
	// and allow it when bigquery.logs.synthesizeInsertID is explicitly false.
	badSplitValues := helmValues(t, map[string]any{
		"sendingQueue": map[string]any{
			"sizer": "items",
			"batch": map[string]any{
				"enabled": true,
				"sizer":   "items",
				"minSize": int64(1000),
				"maxSize": int64(4000),
			},
		},
	})
	if _, err := renderHelmTemplateWithValuesErr(t, "configmap.yaml", badSplitValues); err == nil {
		t.Fatal("negative control failed: configmap.yaml accepted sendingQueue.batch.maxSize > 0 with synthesized log insert IDs enabled")
	}

	explicitUpstreamIDValues := helmValues(t, map[string]any{
		"bigquery": map[string]any{
			"logs": map[string]any{
				"synthesizeInsertID": false,
			},
		},
		"sendingQueue": map[string]any{
			"sizer": "requests",
			"batch": map[string]any{
				"enabled": true,
				"sizer":   "items",
				"minSize": int64(1000),
				"maxSize": int64(4000),
			},
		},
	})
	if _, err := renderHelmTemplateWithValuesErr(t, "configmap.yaml", explicitUpstreamIDValues); err != nil {
		t.Fatalf("configmap.yaml rejected sendingQueue.batch.maxSize > 0 when bigquery.logs.synthesizeInsertID=false: %v", err)
	}
}

func TestHelmHighVolumeLogsOversizedBatchAndRetryBurstZeroDrops(t *testing.T) {
	preset := testsupport.ParseYAMLMap(t, helmChartDir+"/values-high-volume-logs.yaml", testsupport.ReadRepoText(t, helmChartDir+"/values-high-volume-logs.yaml"))
	merged := helmValues(t, preset)
	doc := helmCollectorConfigWithValues(t, merged)
	cfg := decodeExporterConfig(t, "values-high-volume-logs.yaml", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))

	// (a) Single oversized batch (>10,000 records: 15,000 identical logs) on an
	// empty queue must enqueue and export all 15,000 rows with 15,000 distinct
	// synthesized insert_ids and 0 drops.
	t.Run("single_oversized_batch_15000_records_on_empty_queue", func(t *testing.T) {
		totalRows, distinctIDs := exportIdenticalLogsAndCountDistinctInsertIDs(t, cfg, 15000)
		if totalRows != 15000 || distinctIDs != 15000 {
			t.Fatalf("oversized single batch exported (%d rows, %d distinct IDs), want (15000, 15000)", totalRows, distinctIDs)
		}

		// Negative control: under sizer="items" with queue_size=10000, a single
		// 15,000-record batch exceeds queue capacity (15,000 > 10,000) and is
		// immediately rejected on an empty queue.
		srv := bqfake.NewServer(t)
		badCfg := decodeExporterConfig(t, "values-high-volume-logs.yaml", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
		configureFakeLogsEndpoint(badCfg, srv)
		q := *badCfg.QueueSettings.Get()
		q.StorageID = configoptional.None[configstorage.ID]()
		if err := q.Sizer.UnmarshalText([]byte("items")); err != nil {
			t.Fatalf("UnmarshalText(items): %v", err)
		}
		q.QueueSize = 10000
		*badCfg.QueueSettings.Get() = q

		ctx := context.Background()
		exp, err := bigqueryexporter.CreateLogsExporter(ctx, exportertest.NewNopSettings(metadata.Type), badCfg)
		if err != nil {
			t.Fatalf("CreateLogsExporter: %v", err)
		}
		if err := exp.Start(ctx, componenttest.NewNopHost()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		ld := plog.NewLogs()
		sl := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
		ts := pcommon.NewTimestampFromTime(time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC))
		for range 15000 {
			lr := sl.LogRecords().AppendEmpty()
			lr.SetTimestamp(ts)
			lr.Body().SetStr("oversized batch record")
		}
		if err := exp.ConsumeLogs(ctx, ld); err == nil {
			t.Fatal("negative control failed: sizer=items with queue_size=10000 accepted a 15,000-record batch")
		}
		if err := exp.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if got := srv.RowCount("otel_logs"); got != 0 {
			t.Fatalf("negative control wrote %d rows, want 0", got)
		}
	})

	// (b) Multi-batch burst while all 8 consumer workers are parked in retry
	// backoff on retryable errors: 8 initial batches park the 8 workers on
	// Unavailable faults, then 16 additional batches (24 batches * 1,500 logs =
	// 36,000 records total) arrive while the workers are still parked. All 24
	// batches must enqueue with 0 immediate rejections and drain completely once
	// the transient faults clear.
	t.Run("multi_batch_burst_while_8_workers_parked_on_retryable_errors", func(t *testing.T) {
		srv := bqfake.NewServer(t)
		for range 8 {
			srv.EnqueueFault(bqfake.Fault{
				Mode:  bqfake.FaultUnavailable,
				Table: "otel_logs",
			})
		}

		cfgCopy := decodeExporterConfig(t, "values-high-volume-logs.yaml", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
		configureFakeLogsEndpoint(cfgCopy, srv)
		cfgCopy.BackOffConfig.InitialInterval = 150 * time.Millisecond
		cfgCopy.BackOffConfig.RandomizationFactor = 0
		q := *cfgCopy.QueueSettings.Get()
		q.StorageID = configoptional.None[configstorage.ID]()
		*cfgCopy.QueueSettings.Get() = q

		ctx := context.Background()
		exp, err := bigqueryexporter.CreateLogsExporter(ctx, exportertest.NewNopSettings(metadata.Type), cfgCopy)
		if err != nil {
			t.Fatalf("CreateLogsExporter: %v", err)
		}
		if err := exp.Start(ctx, componenttest.NewNopHost()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		// A failed assertion below must still stop the exporter's retrying
		// workers before the fake server's own cleanup closes it, or Close
		// waits on their streams. Cleanups run last-registered first, and the
		// bounded context keeps a stuck Shutdown from hanging the test binary.
		shutdown := sync.OnceValue(func() error {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			return exp.Shutdown(shutdownCtx)
		})
		t.Cleanup(func() { _ = shutdown() })

		makeBatch := func(batchIdx, recordsPerBatch int) plog.Logs {
			ld := plog.NewLogs()
			rl := ld.ResourceLogs().AppendEmpty()
			rl.Resource().Attributes().PutStr("service.name", "edge-proxy")
			sl := rl.ScopeLogs().AppendEmpty()
			ts := pcommon.NewTimestampFromTime(time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC))
			for i := range recordsPerBatch {
				lr := sl.LogRecords().AppendEmpty()
				lr.SetTimestamp(ts)
				lr.SetSeverityNumber(plog.SeverityNumberInfo)
				lr.Body().SetStr("GET /burst 200")
				lr.Attributes().PutInt("batch_idx", int64(batchIdx))
				lr.Attributes().PutInt("record_idx", int64(i))
			}
			return ld
		}

		const (
			workerCount     = 8
			burstBatches    = 16
			totalBatches    = workerCount + burstBatches
			recordsPerBatch = 1500
			wantTotalRows   = totalBatches * recordsPerBatch
		)

		// Dispatch 8 batches to park all 8 workers in retry backoff on the 8
		// Unavailable faults.
		for b := range workerCount {
			if err := exp.ConsumeLogs(ctx, makeBatch(b, recordsPerBatch)); err != nil {
				t.Fatalf("ConsumeLogs(initial worker batch %d): %v", b, err)
			}
		}
		deadline := time.Now().Add(2 * time.Second)
		for {
			_, reqs, _ := srv.Counts()
			if reqs >= workerCount {
				break
			}
			if time.Now().After(deadline) {
				_, reqs, _ := srv.Counts()
				t.Fatalf("timed out waiting for %d workers to hit initial Unavailable faults (got %d requests)", workerCount, reqs)
			}
			time.Sleep(2 * time.Millisecond)
		}

		// While all 8 workers are parked in retry backoff, send a 16-batch burst
		// (24,000 more records; 36,000 total in-flight + queued).
		for b := workerCount; b < totalBatches; b++ {
			if err := exp.ConsumeLogs(ctx, makeBatch(b, recordsPerBatch)); err != nil {
				t.Fatalf("ConsumeLogs(burst batch %d while workers parked): %v", b, err)
			}
		}

		// Wait for retry backoff to clear and drain all 36,000 rows before
		// calling Shutdown (Shutdown cancels active retry sleeps). The drain
		// takes well under a second on an idle machine; the deadline leaves
		// room for a loaded CI runner.
		drainDeadline := time.Now().Add(20 * time.Second)
		for srv.RowCount("otel_logs") < wantTotalRows {
			if time.Now().After(drainDeadline) {
				t.Fatalf("timed out waiting for %d rows to drain after retry burst; got %d", wantTotalRows, srv.RowCount("otel_logs"))
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := shutdown(); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if got := srv.RowCount("otel_logs"); got != wantTotalRows {
			t.Fatalf("drained row count = %d, want %d (zero drops)", got, wantTotalRows)
		}

		// Negative control: with sizer="items" and queue_size=10000, the same
		// 1,500-record batches overflow the 10,000-item limit on batch #7
		// (7 * 1,500 = 10,500 > 10,000) while workers are parked on retry backoff.
		badSrv := bqfake.NewServer(t)
		for range workerCount {
			badSrv.EnqueueFault(bqfake.Fault{
				Mode:  bqfake.FaultUnavailable,
				Table: "otel_logs",
			})
		}
		badCfg := decodeExporterConfig(t, "values-high-volume-logs.yaml", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
		configureFakeLogsEndpoint(badCfg, badSrv)
		badCfg.BackOffConfig.InitialInterval = 2 * time.Second
		badQ := *badCfg.QueueSettings.Get()
		badQ.StorageID = configoptional.None[configstorage.ID]()
		if err := badQ.Sizer.UnmarshalText([]byte("items")); err != nil {
			t.Fatalf("UnmarshalText(items): %v", err)
		}
		badQ.QueueSize = 10000
		*badCfg.QueueSettings.Get() = badQ

		badExp, err := bigqueryexporter.CreateLogsExporter(ctx, exportertest.NewNopSettings(metadata.Type), badCfg)
		if err != nil {
			t.Fatalf("CreateLogsExporter: %v", err)
		}
		if err := badExp.Start(ctx, componenttest.NewNopHost()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		badShutdown := sync.OnceValue(func() error {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			return badExp.Shutdown(shutdownCtx)
		})
		t.Cleanup(func() { _ = badShutdown() })
		var overflowErr error
		for b := range totalBatches {
			if err := badExp.ConsumeLogs(ctx, makeBatch(b, recordsPerBatch)); err != nil {
				overflowErr = err
				break
			}
		}
		_ = badShutdown()
		if overflowErr == nil {
			t.Fatal("negative control failed: sizer=items with queue_size=10000 accepted 36,000 in-flight/queued items without overflowing")
		}
	})
}

func TestHelmSendingQueueBatchMinSizeAndMaxSizeValidation(t *testing.T) {
	// 1. Setting bigquery.logs.synthesizeInsertID=false and
	// sendingQueue.batch.maxSize=4000 (with default minSize=0 in values.yaml or
	// with minSize omitted from values) must explicitly render min_size: 0,
	// pass both cfg.Validate() and confmap.Validate(cfg), and start/export
	// cleanly through a real CreateLogsExporter.
	for _, omitMinSize := range []bool{false, true} {
		name := "default_minSize_zero"
		if omitMinSize {
			name = "omitted_minSize_defaults_to_zero"
		}
		t.Run(name, func(t *testing.T) {
			values := helmValues(t, map[string]any{
				"bigquery": map[string]any{
					"logs": map[string]any{
						"synthesizeInsertID": false,
					},
				},
				"sendingQueue": map[string]any{
					"batch": map[string]any{
						"enabled": true,
						"maxSize": int64(4000),
					},
				},
			})
			if omitMinSize {
				delete(values["sendingQueue"].(map[string]any)["batch"].(map[string]any), "minSize")
			}

			doc := helmCollectorConfigWithValues(t, values)
			if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "sending_queue", "batch", "min_size"); got != 0 {
				t.Fatalf("rendered sending_queue.batch.min_size = %#v, want explicit 0", got)
			}
			if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "sending_queue", "batch", "max_size"); got != 4000 {
				t.Fatalf("rendered sending_queue.batch.max_size = %#v, want 4000", got)
			}

			cfg := decodeExporterConfig(t, name, exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
			if cfg.Logs.SynthesizeInsertID {
				t.Fatalf("cfg.Logs.SynthesizeInsertID = true, want false")
			}
			batchCfg := cfg.QueueSettings.Get().Batch.Get()
			if batchCfg.MinSize != 0 || batchCfg.MaxSize != 4000 {
				t.Fatalf("decoded batch (MinSize, MaxSize) = (%d, %d), want (0, 4000)", batchCfg.MinSize, batchCfg.MaxSize)
			}

			srv := bqfake.NewServer(t)
			cfgCopy := *cfg
			configureFakeLogsEndpoint(&cfgCopy, srv)
			ctx := context.Background()
			exp, err := bigqueryexporter.CreateLogsExporter(ctx, exportertest.NewNopSettings(metadata.Type), &cfgCopy)
			if err != nil {
				t.Fatalf("CreateLogsExporter: %v", err)
			}
			if err := exp.Start(ctx, componenttest.NewNopHost()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			ld := plog.NewLogs()
			lr := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			lr.SetTimestamp(pcommon.NewTimestampFromTime(time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)))
			lr.Body().SetStr("upstream-id-log")
			lr.Attributes().PutStr("logging.googleapis.com/insertId", "up-1")
			if err := exp.ConsumeLogs(ctx, ld); err != nil {
				t.Fatalf("ConsumeLogs: %v", err)
			}
			if err := exp.Shutdown(ctx); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
			if got := srv.RowCount("otel_logs"); got != 1 {
				t.Fatalf("exported %d rows, want 1", got)
			}
		})
	}

	// 2. Negative control: minSize=8192 with maxSize=4000 must fail both
	// configmap.yaml template rendering AND Collector confmap.Validate(cfg).
	badMinGreaterThanMaxValues := helmValues(t, map[string]any{
		"bigquery": map[string]any{
			"logs": map[string]any{
				"synthesizeInsertID": false,
			},
		},
		"sendingQueue": map[string]any{
			"batch": map[string]any{
				"enabled": true,
				"minSize": int64(8192),
				"maxSize": int64(4000),
			},
		},
	})
	if _, err := renderHelmTemplateWithValuesErr(t, "configmap.yaml", badMinGreaterThanMaxValues); err == nil {
		t.Fatal("negative control failed: configmap.yaml accepted sendingQueue.batch.minSize (8192) > maxSize (4000)")
	}

	rawInvalidCfg := bigqueryexporter.CreateDefaultConfig().(*bigqueryexporter.Config)
	rawInvalidCfg.Project = "my-project"
	rawInvalidCfg.Dataset = "otel"
	rawInvalidCfg.Logs.SynthesizeInsertID = false
	batch := rawInvalidCfg.QueueSettings.Get().Batch.GetOrInsertDefault()
	batch.MinSize = 8192
	batch.MaxSize = 4000
	if err := confmap.Validate(rawInvalidCfg); err == nil {
		t.Fatal("negative control failed: confmap.Validate accepted sending_queue.batch.min_size (8192) > max_size (4000)")
	}

	// 3. Nil-safety under missingkey=zero when optional sub-maps (sendingQueue,
	// sendingQueue.batch, bigquery.logs.synthesizeInsertID, autoscaling.behavior)
	// are omitted from Values.
	noSendingQueueValues := helmValues(t, nil)
	delete(noSendingQueueValues, "sendingQueue")
	delete(noSendingQueueValues["bigquery"].(map[string]any)["logs"].(map[string]any), "synthesizeInsertID")
	if _, err := renderHelmTemplateWithValuesErr(t, "configmap.yaml", noSendingQueueValues); err != nil {
		t.Fatalf("configmap.yaml failed under missingkey=zero when sendingQueue and synthesizeInsertID are omitted: %v", err)
	}
	noBehaviorValues := helmValues(t, map[string]any{
		"autoscaling": map[string]any{"enabled": true},
	})
	delete(noBehaviorValues["autoscaling"].(map[string]any), "behavior")
	if _, err := renderHelmTemplateWithValuesErr(t, "hpa.yaml", noBehaviorValues); err != nil {
		t.Fatalf("hpa.yaml failed under missingkey=zero when autoscaling.behavior is omitted: %v", err)
	}
}

// helmValuesEdit changes a complete Values map the way a missing or null
// values block reaches the templates.
type helmValuesEdit func(t *testing.T, values map[string]any)

// helmDrop deletes the key at path, as `helm upgrade --reuse-values` does for
// a block the old release never had and as `--set <path>=null` does for any
// block (Helm deletes a key whose user-supplied value is null).
func helmDrop(path ...string) helmValuesEdit {
	return func(t *testing.T, values map[string]any) {
		t.Helper()
		parent := values
		for _, key := range path[:len(path)-1] {
			next, ok := parent[key].(map[string]any)
			if !ok {
				t.Fatalf("values have no map at %q in %v", key, path)
			}
			parent = next
		}
		delete(parent, path[len(path)-1])
	}
}

// helmSet sets the value at path, creating maps on the way.
func helmSet(value any, path ...string) helmValuesEdit {
	return func(t *testing.T, values map[string]any) {
		t.Helper()
		parent := values
		for _, key := range path[:len(path)-1] {
			next, ok := parent[key].(map[string]any)
			if !ok {
				next = map[string]any{}
				parent[key] = next
			}
			parent = next
		}
		parent[path[len(path)-1]] = value
	}
}

// The emulation must reproduce the failure Helm v3.4.1 reports for a guard
// that relies on and short-circuiting, or the nil-safety tests below prove
// nothing about that release.
func TestHelmFuncsEvaluateEveryAndOrArgumentLikeHelm341(t *testing.T) {
	for _, src := range []string{
		`{{ if and (hasKey .Values "x") .Values.x.y }}set{{ end }}`,
		`{{ if or (not (hasKey .Values "x")) .Values.x.y }}unset{{ end }}`,
	} {
		tmpl, err := template.New("guard").Option("missingkey=zero").Funcs(helmFuncs).Parse(src)
		if err != nil {
			t.Fatal(err)
		}
		err = tmpl.Execute(io.Discard, map[string]any{"Values": map[string]any{}})
		if err == nil || !strings.Contains(err.Error(), "nil pointer evaluating interface {}.y") {
			t.Errorf("%s with no x: err = %v, want the nil pointer error Helm v3.4.1 reports", src, err)
		}
	}
	funcs := template.FuncMap{"default": func(def, val any) any {
		if val == nil {
			return def
		}
		return val
	}}
	for k, v := range helmFuncs {
		funcs[k] = v
	}
	tmpl := template.Must(template.New("bound").Option("missingkey=zero").Funcs(funcs).Parse(
		`{{ $x := .Values.x | default dict }}{{ if and (hasKey $x "y") $x.y }}set{{ else }}unset{{ end }}`))
	var out strings.Builder
	if err := tmpl.Execute(&out, map[string]any{"Values": map[string]any{}}); err != nil || out.String() != "unset" {
		t.Errorf("default dict binding = (%q, %v), want (\"unset\", nil)", out.String(), err)
	}
}

// Every template renders when a values block is missing or null: a release
// installed before persistence, autoscaling, sendingQueue, and
// write.backpressure existed keeps its old values on `helm upgrade
// --reuse-values`, and `--set persistence=null` removes a block the same way.
// CI renders the same combinations with real Helm v3.4.1 and the latest Helm.
func TestHelmTemplatesRenderWithMissingOrNullValueBlocks(t *testing.T) {
	templates := []string{"configmap.yaml", "deployment.yaml", "hpa.yaml", "pvc.yaml", "service.yaml"}
	preReuseValues := []helmValuesEdit{
		helmDrop("persistence"), helmDrop("autoscaling"), helmDrop("sendingQueue"),
		helmDrop("terminationGracePeriodSeconds"), helmDrop("write", "backpressure"),
		helmDrop("telemetry"),
	}
	for _, tc := range []struct {
		name  string
		edits []helmValuesEdit
		// kind is the workload deployment.yaml renders.
		kind string
		// hpaKind is the HPA scale target, or "" when hpa.yaml renders empty.
		hpaKind string
		// fileStorage reports whether the ConfigMap wires file_storage.
		fileStorage bool
	}{
		{name: "values of a release installed before persistence and autoscaling", edits: preReuseValues, kind: "Deployment"},
		{name: "same, with persistentQueue enabled", edits: append(slices.Clone(preReuseValues), helmSet(true, "persistentQueue", "enabled")), kind: "StatefulSet", fileStorage: true},
		{name: "persistence omitted", edits: []helmValuesEdit{helmDrop("persistence")}, kind: "Deployment"},
		{name: "persistence null", edits: []helmValuesEdit{helmSet(nil, "persistence")}, kind: "Deployment"},
		{name: "autoscaling omitted", edits: []helmValuesEdit{helmDrop("autoscaling")}, kind: "Deployment"},
		{name: "autoscaling null", edits: []helmValuesEdit{helmSet(nil, "autoscaling")}, kind: "Deployment"},
		{name: "persistence and autoscaling null", edits: []helmValuesEdit{helmSet(nil, "persistence"), helmSet(nil, "autoscaling")}, kind: "Deployment"},
		{name: "persistentQueue omitted", edits: []helmValuesEdit{helmDrop("persistentQueue")}, kind: "Deployment"},
		{name: "persistentQueue null", edits: []helmValuesEdit{helmSet(nil, "persistentQueue")}, kind: "Deployment"},
		{name: "persistentQueue null with autoscaling enabled", edits: []helmValuesEdit{helmSet(nil, "persistentQueue"), helmSet(true, "autoscaling", "enabled")}, kind: "Deployment", hpaKind: "Deployment"},
		{name: "persistentQueue enabled with persistence and autoscaling null", edits: []helmValuesEdit{helmSet(nil, "persistence"), helmSet(nil, "autoscaling"), helmSet(true, "persistentQueue", "enabled")}, kind: "StatefulSet", fileStorage: true},
		{name: "persistence enabled with autoscaling omitted", edits: []helmValuesEdit{helmDrop("autoscaling"), helmSet(true, "persistence", "enabled")}, kind: "Deployment", fileStorage: true},
		{name: "autoscaling enabled without behavior", edits: []helmValuesEdit{helmSet(true, "autoscaling", "enabled"), helmDrop("autoscaling", "behavior")}, kind: "Deployment", hpaKind: "Deployment"},
		{name: "autoscaling enabled with persistence null", edits: []helmValuesEdit{helmSet(nil, "persistence"), helmSet(true, "autoscaling", "enabled")}, kind: "Deployment", hpaKind: "Deployment"},
		{name: "sendingQueue.batch omitted", edits: []helmValuesEdit{helmDrop("sendingQueue", "batch")}, kind: "Deployment"},
		{name: "write.backpressure null", edits: []helmValuesEdit{helmSet(nil, "write", "backpressure")}, kind: "Deployment"},
		{name: "bigquery.logs null", edits: []helmValuesEdit{helmSet(nil, "bigquery", "logs")}, kind: "Deployment"},
		{name: "bigquery.traces and bigquery.metrics null", edits: []helmValuesEdit{helmSet(nil, "bigquery", "traces"), helmSet(nil, "bigquery", "metrics")}, kind: "Deployment"},
		{name: "offload, quarantine, and redaction null", edits: []helmValuesEdit{helmSet(nil, "offload"), helmSet(nil, "quarantine"), helmSet(nil, "redaction")}, kind: "Deployment"},
		{name: "healthCheck omitted", edits: []helmValuesEdit{helmDrop("healthCheck")}, kind: "Deployment"},
		{name: "healthCheck null with persistentQueue enabled", edits: []helmValuesEdit{helmSet(nil, "healthCheck"), helmSet(true, "persistentQueue", "enabled")}, kind: "StatefulSet", fileStorage: true},
		{name: "telemetry omitted", edits: []helmValuesEdit{helmDrop("telemetry")}, kind: "Deployment"},
		{name: "telemetry null", edits: []helmValuesEdit{helmSet(nil, "telemetry")}, kind: "Deployment"},
		{name: "telemetry.metrics null with persistentQueue enabled", edits: []helmValuesEdit{helmSet(nil, "telemetry", "metrics"), helmSet(true, "persistentQueue", "enabled")}, kind: "StatefulSet", fileStorage: true},
		{name: "persistentQueue.serviceName omitted and null with persistentQueue enabled", edits: []helmValuesEdit{helmDrop("persistentQueue", "serviceName"), helmSet(true, "persistentQueue", "enabled")}, kind: "StatefulSet", fileStorage: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := helmValues(t, nil)
			for _, edit := range tc.edits {
				edit(t, values)
			}
			rendered := map[string]string{}
			for _, tmpl := range templates {
				out, err := renderHelmTemplateWithValuesErr(t, tmpl, values)
				if err != nil {
					t.Fatalf("rendering %s: %v", tmpl, err)
				}
				if strings.Contains(out, "<no value>") {
					t.Errorf("%s has an undefined value:\n%s", tmpl, out)
				}
				rendered[tmpl] = out
			}
			if got := testsupport.ParseYAMLMap(t, "deployment.yaml", rendered["deployment.yaml"])["kind"]; got != tc.kind {
				t.Errorf("deployment.yaml kind = %v, want %s", got, tc.kind)
			}
			if tc.hpaKind == "" {
				if got := strings.TrimSpace(rendered["hpa.yaml"]); got != "" {
					t.Errorf("hpa.yaml rendered with autoscaling off:\n%s", got)
				}
			} else if got := testsupport.YAMLPath(testsupport.ParseYAMLMap(t, "hpa.yaml", rendered["hpa.yaml"]), "spec", "scaleTargetRef", "kind"); got != tc.hpaKind {
				t.Errorf("hpa.yaml scaleTargetRef.kind = %v, want %s", got, tc.hpaKind)
			}
			doc := helmCollectorConfigFromManifest(t, rendered["configmap.yaml"])
			if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "sending_queue", "storage") == "file_storage"; got != tc.fileStorage {
				t.Errorf("sending_queue.storage is file_storage = %v, want %v", got, tc.fileStorage)
			}
			decodeExporterConfig(t, tc.name, exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
		})
	}

	// File storage keeps its queue in persistentQueue.mountPath, so turning
	// persistence on with persistentQueue removed fails with a message that
	// says so instead of a nil pointer.
	values := helmValues(t, nil)
	helmSet(nil, "persistentQueue")(t, values)
	helmSet(true, "persistence", "enabled")(t, values)
	if _, err := renderHelmTemplateWithValuesErr(t, "configmap.yaml", values); err == nil ||
		!strings.Contains(err.Error(), "persistentQueue.mountPath must be set") {
		t.Errorf("configmap.yaml with persistence on and persistentQueue null: err = %v, want the mountPath guard", err)
	}
}

// A block that is missing or null renders as empty, so the values a resource
// cannot do without get their own guards: an HPA needs both replica bounds,
// and a claim or volume the chart creates needs its access modes and size.
// Without them, Kubernetes would refuse the manifest instead of the render
// failing with a message.
func TestHelmFailGuardsForMissingRequiredValues(t *testing.T) {
	for _, tc := range []struct {
		name     string
		template string
		edits    []helmValuesEdit
		// wantErr is the guard message, or "" when the template must render.
		wantErr string
	}{
		{name: "autoscaling defaults render", template: "hpa.yaml", edits: []helmValuesEdit{helmSet(true, "autoscaling", "enabled")}},
		{name: "minReplicas omitted", template: "hpa.yaml", edits: []helmValuesEdit{helmSet(true, "autoscaling", "enabled"), helmDrop("autoscaling", "minReplicas")}, wantErr: "autoscaling.minReplicas must be set"},
		{name: "minReplicas empty", template: "hpa.yaml", edits: []helmValuesEdit{helmSet(true, "autoscaling", "enabled"), helmSet("", "autoscaling", "minReplicas")}, wantErr: "autoscaling.minReplicas must be set"},
		{name: "maxReplicas null", template: "hpa.yaml", edits: []helmValuesEdit{helmSet(true, "autoscaling", "enabled"), helmSet(nil, "autoscaling", "maxReplicas")}, wantErr: "autoscaling.maxReplicas must be set"},
		{name: "autoscaling enabled on values from before autoscaling existed", template: "hpa.yaml", edits: []helmValuesEdit{helmDrop("autoscaling"), helmSet(true, "autoscaling", "enabled")}, wantErr: "autoscaling.minReplicas must be set"},
		{name: "persistence defaults render", template: "pvc.yaml", edits: []helmValuesEdit{helmSet(true, "persistence", "enabled")}},
		{name: "accessModes omitted", template: "pvc.yaml", edits: []helmValuesEdit{helmSet(true, "persistence", "enabled"), helmDrop("persistence", "accessModes")}, wantErr: "persistence.accessModes must list at least one access mode"},
		{name: "accessModes empty", template: "pvc.yaml", edits: []helmValuesEdit{helmSet(true, "persistence", "enabled"), helmSet([]any{}, "persistence", "accessModes")}, wantErr: "persistence.accessModes must list at least one access mode"},
		{name: "size omitted", template: "pvc.yaml", edits: []helmValuesEdit{helmSet(true, "persistence", "enabled"), helmDrop("persistence", "size")}, wantErr: "persistence.size must be set"},
		{name: "size empty", template: "pvc.yaml", edits: []helmValuesEdit{helmSet(true, "persistence", "enabled"), helmSet("", "persistence", "size")}, wantErr: "persistence.size must be set"},
		{name: "persistence enabled on values from before persistence existed", template: "pvc.yaml", edits: []helmValuesEdit{helmDrop("persistence"), helmSet(true, "persistence", "enabled")}, wantErr: "persistence.accessModes must list at least one access mode"},
		{name: "existing claim needs neither", template: "pvc.yaml", edits: []helmValuesEdit{helmSet(true, "persistence", "enabled"), helmSet("claim", "persistence", "existingClaim"), helmDrop("persistence", "accessModes"), helmDrop("persistence", "size")}},
		{name: "persistentQueue defaults render", template: "deployment.yaml", edits: []helmValuesEdit{helmSet(true, "persistentQueue", "enabled")}},
		{name: "persistentQueue size omitted", template: "deployment.yaml", edits: []helmValuesEdit{helmSet(true, "persistentQueue", "enabled"), helmDrop("persistentQueue", "size")}, wantErr: "persistentQueue.size must be set"},
		{name: "persistentQueue size empty", template: "deployment.yaml", edits: []helmValuesEdit{helmSet(true, "persistentQueue", "enabled"), helmSet("", "persistentQueue", "size")}, wantErr: "persistentQueue.size must be set"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := helmValues(t, nil)
			for _, edit := range tc.edits {
				edit(t, values)
			}
			out, err := renderHelmTemplateWithValuesErr(t, tc.template, values)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("rendering %s: %v", tc.template, err)
				}
				if strings.Contains(out, "<no value>") {
					t.Errorf("%s has an undefined value:\n%s", tc.template, out)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("rendering %s: err = %v, want the guard %q", tc.template, err, tc.wantErr)
			}
		})
	}
}

// The batch-split guard and the rendered synthesize_insert_id read
// bigquery.logs.synthesizeInsertID the same way: only a case-insensitive
// "false" turns synthesis off, so "FALSE" allows sendingQueue.batch.maxSize
// > 0 and renders synthesize_insert_id: false, while anything else keeps
// synthesis on and the guard refuses the split.
func TestHelmSynthesizeInsertIDSpellingsAgreeWithBatchSplitGuard(t *testing.T) {
	for _, tc := range []struct {
		value      any
		synthesize bool
	}{
		{false, false}, {"false", false}, {"FALSE", false}, {"False", false},
		{true, true}, {"true", true}, {"TRUE", true}, {nil, true}, {"", true}, {"no", true},
	} {
		t.Run(fmt.Sprintf("%T(%v)", tc.value, tc.value), func(t *testing.T) {
			values := helmValues(t, map[string]any{
				"bigquery": map[string]any{"logs": map[string]any{"synthesizeInsertID": tc.value}},
				"sendingQueue": map[string]any{"batch": map[string]any{
					"enabled": true,
					"maxSize": int64(4000),
				}},
			})
			out, err := renderHelmTemplateWithValuesErr(t, "configmap.yaml", values)
			if tc.synthesize {
				if err == nil || !strings.Contains(err.Error(), "sendingQueue.batch.maxSize > 0 splits log batches") {
					t.Fatalf("err = %v, want the batch-split guard while synthesis stays on", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("configmap.yaml refused maxSize 4000 with synthesis off: %v", err)
			}
			doc := helmCollectorConfigFromManifest(t, out)
			if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "logs", "synthesize_insert_id"); got != false {
				t.Errorf("rendered logs.synthesize_insert_id = %#v, want false", got)
			}
			if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "sending_queue", "batch", "max_size"); got != 4000 {
				t.Errorf("rendered sending_queue.batch.max_size = %#v, want 4000", got)
			}
			cfg := decodeExporterConfig(t, "synthesizeInsertID", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
			if cfg.Logs.SynthesizeInsertID {
				t.Error("decoded Logs.SynthesizeInsertID = true, want false")
			}
		})
	}
}

func TestHelmPersistentQueueDisablesHPAScaleDown(t *testing.T) {
	// 1. High-volume logs preset must render selectPolicy: Disabled under behavior.scaleDown.
	preset := testsupport.ParseYAMLMap(t, helmChartDir+"/values-high-volume-logs.yaml", testsupport.ReadRepoText(t, helmChartDir+"/values-high-volume-logs.yaml"))
	hvHPA := testsupport.ParseYAMLMap(t, "high-volume hpa.yaml", renderHelmTemplateWithValues(t, "hpa.yaml", helmValues(t, preset)))
	if got := testsupport.YAMLPath(hvHPA, "spec", "behavior", "scaleDown", "selectPolicy"); got != "Disabled" {
		t.Errorf("values-high-volume-logs.yaml HPA spec.behavior.scaleDown.selectPolicy = %v, want Disabled", got)
	}

	// 2. Enabling persistentQueue + autoscaling on default values automatically defaults scaleDown.selectPolicy to Disabled.
	autoDisabledValues := helmValues(t, map[string]any{
		"persistentQueue": map[string]any{"enabled": true},
		"autoscaling":     map[string]any{"enabled": true},
	})
	autoHPA := testsupport.ParseYAMLMap(t, "persistentQueue hpa.yaml", renderHelmTemplateWithValues(t, "hpa.yaml", autoDisabledValues))
	if got := testsupport.YAMLPath(autoHPA, "spec", "behavior", "scaleDown", "selectPolicy"); got != "Disabled" {
		t.Errorf("persistentQueue+autoscaling HPA spec.behavior.scaleDown.selectPolicy = %v, want Disabled", got)
	}

	// 3. Stateless Deployment HPA keeps normal scaleDown behavior (selectPolicy unset) by default,
	// and honors an explicit selectPolicy: Disabled override when operators opt out of stateless scale-in.
	statelessValues := helmValues(t, map[string]any{
		"autoscaling": map[string]any{"enabled": true},
	})
	statelessHPA := testsupport.ParseYAMLMap(t, "stateless hpa.yaml", renderHelmTemplateWithValues(t, "hpa.yaml", statelessValues))
	if got := testsupport.YAMLPath(statelessHPA, "spec", "behavior", "scaleDown", "selectPolicy"); got != nil {
		t.Errorf("stateless HPA spec.behavior.scaleDown.selectPolicy = %v, want nil", got)
	}
	if got := testsupport.YAMLPath(statelessHPA, "spec", "behavior", "scaleDown", "stabilizationWindowSeconds"); got != 300 {
		t.Errorf("stateless HPA spec.behavior.scaleDown.stabilizationWindowSeconds = %v, want 300", got)
	}

	statelessDisabledValues := helmValues(t, map[string]any{
		"persistentQueue": map[string]any{"enabled": false},
		"autoscaling": map[string]any{
			"enabled": true,
			"behavior": map[string]any{
				"scaleDownStabilizationWindowSeconds": int64(600),
				"scaleDown": map[string]any{
					"selectPolicy": "Disabled",
				},
			},
		},
	})
	statelessDisabledHPA := testsupport.ParseYAMLMap(t, "stateless disabled hpa.yaml", renderHelmTemplateWithValues(t, "hpa.yaml", statelessDisabledValues))
	if got := testsupport.YAMLPath(statelessDisabledHPA, "spec", "scaleTargetRef", "kind"); got != "Deployment" {
		t.Errorf("stateless disabled HPA scaleTargetRef.kind = %v, want Deployment", got)
	}
	if got := testsupport.YAMLPath(statelessDisabledHPA, "spec", "behavior", "scaleDown", "selectPolicy"); got != "Disabled" {
		t.Errorf("stateless disabled HPA spec.behavior.scaleDown.selectPolicy = %v, want Disabled", got)
	}
	if got := testsupport.YAMLPath(statelessDisabledHPA, "spec", "behavior", "scaleDown", "stabilizationWindowSeconds"); got != 600 {
		t.Errorf("stateless disabled HPA spec.behavior.scaleDown.stabilizationWindowSeconds = %v, want 600", got)
	}

	// Negative control: invalid stateless selectPolicy value must fail render.
	invalidStatelessPolicy := helmValues(t, map[string]any{
		"persistentQueue": map[string]any{"enabled": false},
		"autoscaling": map[string]any{
			"enabled": true,
			"behavior": map[string]any{
				"scaleDown": map[string]any{
					"selectPolicy": "InvalidPolicy",
				},
			},
		},
	})
	if _, err := renderHelmTemplateWithValuesErr(t, "hpa.yaml", invalidStatelessPolicy); err == nil {
		t.Fatal("negative control failed: hpa.yaml accepted invalid stateless scaleDown.selectPolicy")
	}

	// 4. Negative control: explicitly overriding selectPolicy away from Disabled with persistentQueue.enabled=true must fail render.
	overrideScaleDown := helmValues(t, map[string]any{
		"persistentQueue": map[string]any{"enabled": true},
		"autoscaling": map[string]any{
			"enabled": true,
			"behavior": map[string]any{
				"scaleDown": map[string]any{
					"selectPolicy": "Max",
				},
			},
		},
	})
	if _, err := renderHelmTemplateWithValuesErr(t, "hpa.yaml", overrideScaleDown); err == nil {
		t.Fatal("negative control failed: hpa.yaml allowed non-Disabled scaleDown.selectPolicy with persistentQueue.enabled=true")
	}
}

func TestHelmStandaloneDeploymentPersistenceGuardsAndRecreateStrategy(t *testing.T) {
	// (i) Deployment + persistence.enabled=true + replicaCount=1 renders strategy.type: Recreate.
	singleReplicaPVC := helmValues(t, map[string]any{
		"persistence":  map[string]any{"enabled": true},
		"replicaCount": int64(1),
	})
	deployDoc := testsupport.ParseYAMLMap(t, "persistence deployment.yaml", renderHelmTemplateWithValues(t, "deployment.yaml", singleReplicaPVC))
	if got := deployDoc["kind"]; got != "Deployment" {
		t.Fatalf("persistence deployment.yaml kind = %v, want Deployment", got)
	}
	if got := testsupport.YAMLPath(deployDoc, "spec", "strategy", "type"); got != "Recreate" {
		t.Errorf("persistence deployment.yaml spec.strategy.type = %v, want Recreate (avoids RWO + bbolt lock deadlock during rollout)", got)
	}

	// Default stateless Deployment omits explicit Recreate strategy (uses default RollingUpdate),
	// and StatefulSet (persistentQueue.enabled=true) never emits Deployment-only spec.strategy.
	defaultDeploy := testsupport.ParseYAMLMap(t, "default deployment.yaml", renderHelmTemplateWithValues(t, "deployment.yaml", helmValues(t, nil)))
	if got := testsupport.YAMLPath(defaultDeploy, "spec", "strategy"); got != nil {
		t.Errorf("default stateless deployment.yaml spec.strategy = %v, want nil", got)
	}
	stsDeploy := testsupport.ParseYAMLMap(t, "statefulset deployment.yaml", renderHelmTemplateWithValues(t, "deployment.yaml", helmValues(t, map[string]any{
		"persistentQueue": map[string]any{"enabled": true},
	})))
	if got := testsupport.YAMLPath(stsDeploy, "spec", "strategy"); got != nil {
		t.Errorf("StatefulSet deployment.yaml spec.strategy = %v, want nil", got)
	}

	// (ii) Negative control: Deployment + persistence.enabled=true + autoscaling.enabled=true must fail render.
	withAutoscaling := helmValues(t, map[string]any{
		"persistence": map[string]any{"enabled": true},
		"autoscaling": map[string]any{"enabled": true},
	})
	for _, tmpl := range []string{"deployment.yaml", "hpa.yaml", "pvc.yaml"} {
		if _, err := renderHelmTemplateWithValuesErr(t, tmpl, withAutoscaling); err == nil {
			t.Errorf("negative control failed: %s rendered without error for persistence.enabled=true + autoscaling.enabled=true", tmpl)
		}
	}

	// (iii) Negative control: Deployment + persistence.enabled=true + replicaCount=2 must fail render
	// for both --set int64(2) and values-file float64(2).
	for _, repVal := range []any{int64(2), float64(2)} {
		withTwoReplicas := helmValues(t, map[string]any{
			"persistence":  map[string]any{"enabled": true},
			"replicaCount": repVal,
		})
		for _, tmpl := range []string{"deployment.yaml", "pvc.yaml"} {
			if _, err := renderHelmTemplateWithValuesErr(t, tmpl, withTwoReplicas); err == nil {
				t.Errorf("negative control failed: %s rendered without error for persistence.enabled=true + replicaCount=%T(%v)", tmpl, repVal, repVal)
			}
		}
	}

	// (iv) Negative control: setting both persistence.enabled=true and persistentQueue.enabled=true must fail render.
	bothPersistenceModes := helmValues(t, map[string]any{
		"persistence":     map[string]any{"enabled": true},
		"persistentQueue": map[string]any{"enabled": true},
	})
	for _, tmpl := range []string{"deployment.yaml", "pvc.yaml"} {
		if _, err := renderHelmTemplateWithValuesErr(t, tmpl, bothPersistenceModes); err == nil {
			t.Errorf("negative control failed: %s rendered without error when both persistence.enabled and persistentQueue.enabled are true", tmpl)
		}
	}
}

func TestHelmHPAMetricNamesAndTemplateFailGuards(t *testing.T) {
	// 1. exporterhelper v0.165.0 does not emit otelcol_exporter_queue_oldest_item_age_seconds;
	// verify chart values, templates, and docs never advertise it or queueAgeMetric.
	for _, path := range []string{
		helmChartDir + "/values.yaml",
		helmChartDir + "/values-high-volume-logs.yaml",
		helmChartDir + "/templates/hpa.yaml",
		"README.md",
		"deploy/README.md",
		"docs/cost-estimation.md",
		"docs/operator-guides/load-testbench-and-sizing.md",
	} {
		text := testsupport.ReadRepoText(t, path)
		if strings.Contains(text, "otelcol_exporter_queue_oldest_item_age_seconds") {
			t.Errorf("%s still references nonexistent v0.165.0 metric otelcol_exporter_queue_oldest_item_age_seconds", path)
		}
	}
	for _, path := range []string{
		helmChartDir + "/values.yaml",
		helmChartDir + "/values-high-volume-logs.yaml",
	} {
		if strings.Contains(testsupport.ReadRepoText(t, path), "queueAgeMetric") {
			t.Errorf("%s still defines unsupported queueAgeMetric", path)
		}
	}

	// 2. Verify admittedRateMetric and queueDepthMetric render valid Pods metrics,
	// and deploy/README.md documents the rate() metrics-adapter rule for the
	// cumulative counter otelcol_receiver_accepted_log_records.
	validPodMetrics := helmValues(t, map[string]any{
		"autoscaling": map[string]any{
			"enabled": true,
			"admittedRateMetric": map[string]any{
				"enabled":            true,
				"name":               "otelcol_receiver_accepted_log_records",
				"targetAverageValue": "10000",
			},
			"queueDepthMetric": map[string]any{
				"enabled":            true,
				"name":               "otelcol_exporter_queue_size",
				"targetAverageValue": "500",
			},
		},
	})
	hpaManifest := renderHelmTemplateWithValues(t, "hpa.yaml", validPodMetrics)
	if err := validateSafeHPAScalingManifest(hpaManifest); err != nil {
		t.Fatalf("valid admittedRateMetric + queueDepthMetric HPA failed validation: %v\n%s", err, hpaManifest)
	}
	deployReadme := testsupport.ReadRepoText(t, "deploy/README.md")
	if !strings.Contains(deployReadme, "rate(") || !strings.Contains(deployReadme, "otelcol_receiver_accepted_log_records") {
		t.Errorf("deploy/README.md must document the Prometheus/GCM adapter rate() rule for cumulative counter otelcol_receiver_accepted_log_records")
	}

	// 3. Negative control: setting ANY HPA metric slot to any backpressure metric
	// (including backpressure_level and backpressure_events, whether enabled=true or
	// enabled=false, regardless of case) MUST fail template rendering itself.
	for _, slot := range []string{"admittedRateMetric", "queueDepthMetric", "queueAgeMetric"} {
		for _, enabled := range []bool{true, false} {
			for _, badName := range []string{
				"otelcol_exporter_bigquery_backpressure_level",
				"otelcol_exporter_bigquery_backpressure_events",
				"OTELCOL_EXPORTER_BIGQUERY_BACKPRESSURE_LEVEL",
			} {
				badValues := helmValues(t, map[string]any{
					"autoscaling": map[string]any{
						"enabled": true,
						slot: map[string]any{
							"enabled":            enabled,
							"name":               badName,
							"targetAverageValue": "1",
						},
					},
				})
				if _, err := renderHelmTemplateWithValuesErr(t, "hpa.yaml", badValues); err == nil {
					t.Errorf("negative control failed: hpa.yaml rendered without error when %s (enabled=%v) used forbidden metric %q", slot, enabled, badName)
				}
			}
		}
	}

	// 4. Negative control: enabling legacy queueAgeMetric with any metric name must fail render on v0.165.0.
	legacyAgeValues := helmValues(t, map[string]any{
		"autoscaling": map[string]any{
			"enabled": true,
			"queueAgeMetric": map[string]any{
				"enabled":            true,
				"name":               "custom_queue_age_seconds",
				"targetAverageValue": "30",
			},
		},
	})
	if _, err := renderHelmTemplateWithValuesErr(t, "hpa.yaml", legacyAgeValues); err == nil {
		t.Fatal("negative control failed: hpa.yaml accepted unsupported queueAgeMetric.enabled=true")
	}

	// 5. Negative control: disabling CPU with all pod metrics disabled must fail render rather than emitting empty spec.metrics.
	noMetricsValues := helmValues(t, map[string]any{
		"autoscaling": map[string]any{
			"enabled":                        true,
			"targetCPUUtilizationPercentage": int64(0),
		},
	})
	if _, err := renderHelmTemplateWithValuesErr(t, "hpa.yaml", noMetricsValues); err == nil {
		t.Fatal("negative control failed: hpa.yaml accepted autoscaling.enabled=true with zero active metrics")
	}
}

func TestGCSBatchLoaderSpecForbidsLiveStagingTTLAndRequiresManifestOrphanReaper(t *testing.T) {
	const specPath = "docs/architecture/gcs-batch-row-loader.md"
	spec := testsupport.ReadRepoText(t, specPath)
	if !strings.Contains(spec, "../adr/0001-schema-v1-and-high-volume-logs.md") {
		t.Errorf("%s must link to ../adr/0001-schema-v1-and-high-volume-logs.md", specPath)
	}

	// Every relative Markdown link in the spec must resolve on disk.
	linkRE := regexp.MustCompile(`\]\(([^)#\s]+)(?:#[^)]+)?\)`)
	for _, m := range linkRE.FindAllStringSubmatch(spec, -1) {
		target := m[1]
		if strings.Contains(target, "://") {
			continue
		}
		resolved := filepath.Clean(filepath.Join(testsupport.RepoRoot(t), filepath.Dir(specPath), target))
		if _, err := os.Stat(resolved); err != nil {
			t.Errorf("%s links to nonexistent path %q (resolved: %s)", specPath, target, resolved)
		}
	}

	// Must not instruct applying a bucket lifecycle Delete rule across the whole staging prefix,
	// and must specify manifest-aware orphan reaping for unreferenced objects only.
	if strings.Contains(spec, "Configure a GCS Object Lifecycle policy on the staging bucket/prefix (`Delete`") ||
		strings.Contains(spec, "reaped by bucket TTL") {
		t.Errorf("%s still instructs applying an unconditional bucket lifecycle Delete TTL to the live staging prefix", specPath)
	}
	lowerSpec := strings.ToLower(spec)
	for _, requiredPhrase := range []string{
		"never apply",
		"manifests/pending",
		"otel_quarantine",
		"orphan",
		"unreferenced",
		"serialized",
	} {
		if !strings.Contains(lowerSpec, requiredPhrase) {
			t.Errorf("%s missing manifest-aware orphan GC requirement %q", specPath, requiredPhrase)
		}
	}
}

func TestHelmConfigMapPartitioningClusteringAndSearchIndex(t *testing.T) {
	checkDefaults := func(t *testing.T, manifest string, doc map[string]any, cfg *bigqueryexporter.Config) {
		t.Helper()
		if strings.Contains(manifest, "<no value>") {
			t.Fatalf("rendered manifest contains <no value>:\n%s", manifest)
		}
		for _, signal := range []string{"traces", "logs", "metrics"} {
			for _, key := range []string{"partition_granularity", "clustering", "search_index"} {
				if got := testsupport.YAMLPath(doc, "exporters", "bigquery", signal, key); got != nil {
					t.Errorf("rendered %s.%s = %#v, want omitted", signal, key, got)
				}
			}
		}
		if cfg.Traces.PartitionGranularity != schema.PartitionGranularityHour ||
			cfg.Logs.PartitionGranularity != schema.PartitionGranularityDay ||
			cfg.Metrics.PartitionGranularity != schema.PartitionGranularityDay {
			t.Errorf("decoded partition_granularity = (%q, %q, %q), want (HOUR, DAY, DAY)",
				cfg.Traces.PartitionGranularity, cfg.Logs.PartitionGranularity, cfg.Metrics.PartitionGranularity)
		}
		if cfg.Traces.SearchIndex.Analyzer != schema.SearchAnalyzerNoOp ||
			cfg.Logs.SearchIndex.Analyzer != schema.SearchAnalyzerNoOp ||
			cfg.Metrics.SearchIndex.Analyzer != schema.SearchAnalyzerNoOp {
			t.Errorf("decoded search_index.analyzer = (%q, %q, %q), want NO_OP_ANALYZER",
				cfg.Traces.SearchIndex.Analyzer, cfg.Logs.SearchIndex.Analyzer, cfg.Metrics.SearchIndex.Analyzer)
		}
		if len(cfg.Traces.Clustering) != 0 || len(cfg.Logs.Clustering) != 0 || len(cfg.Metrics.Clustering) != 0 {
			t.Errorf("decoded clustering = (%v, %v, %v), want empty",
				cfg.Traces.Clustering, cfg.Logs.Clustering, cfg.Metrics.Clustering)
		}
		if len(cfg.Traces.SearchIndex.Columns) != 0 || len(cfg.Logs.SearchIndex.Columns) != 0 || len(cfg.Metrics.SearchIndex.Columns) != 0 {
			t.Errorf("decoded search_index.columns = (%v, %v, %v), want empty",
				cfg.Traces.SearchIndex.Columns, cfg.Logs.SearchIndex.Columns, cfg.Metrics.SearchIndex.Columns)
		}
	}

	t.Run("default values omit keys and preserve Go defaults", func(t *testing.T) {
		manifest := renderHelmConfigMap(t, nil)
		doc := helmCollectorConfigFromManifest(t, manifest)
		cfg := decodeExporterConfig(t, "default values", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
		checkDefaults(t, manifest, doc, cfg)
	})

	t.Run("null and empty searchIndex maps omit keys without template errors", func(t *testing.T) {
		manifest := renderHelmConfigMap(t, map[string]any{
			"bigquery": map[string]any{
				"traces": map[string]any{
					"partitionGranularity": nil,
					"clustering":           nil,
					"searchIndex":          nil,
				},
				"logs": map[string]any{
					"partitionGranularity": "",
					"clustering":           []any{},
					"searchIndex":          map[string]any{"columns": nil, "analyzer": nil},
				},
				"metrics": map[string]any{
					"partitionGranularity": nil,
					"clustering":           nil,
					"searchIndex":          map[string]any{},
				},
			},
		})
		doc := helmCollectorConfigFromManifest(t, manifest)
		cfg := decodeExporterConfig(t, "null/empty layout and searchIndex", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
		checkDefaults(t, manifest, doc, cfg)
	})

	t.Run("omitted keys omit YAML keys and preserve Go defaults", func(t *testing.T) {
		values := helmValues(t, nil)
		bq := values["bigquery"].(map[string]any)
		for _, signal := range []string{"traces", "logs", "metrics"} {
			sigMap := bq[signal].(map[string]any)
			delete(sigMap, "partitionGranularity")
			delete(sigMap, "clustering")
			delete(sigMap, "searchIndex")
		}
		manifest := renderHelmConfigMapWithValues(t, values)
		doc := helmCollectorConfigFromManifest(t, manifest)
		cfg := decodeExporterConfig(t, "omitted layout and searchIndex keys", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
		checkDefaults(t, manifest, doc, cfg)
	})

	t.Run("explicit partitionGranularity override renders and decodes", func(t *testing.T) {
		doc := helmCollectorConfig(t, map[string]any{
			"bigquery": map[string]any{
				"traces":  map[string]any{"partitionGranularity": "DAY"},
				"logs":    map[string]any{"partitionGranularity": "HOUR"},
				"metrics": map[string]any{"partitionGranularity": "HOUR"},
			},
		})
		for _, tc := range []struct {
			signal string
			want   string
		}{
			{"traces", "DAY"},
			{"logs", "HOUR"},
			{"metrics", "HOUR"},
		} {
			if got := testsupport.YAMLPath(doc, "exporters", "bigquery", tc.signal, "partition_granularity"); got != tc.want {
				t.Errorf("rendered %s.partition_granularity = %#v, want %q", tc.signal, got, tc.want)
			}
			if got := testsupport.YAMLPath(doc, "exporters", "bigquery", tc.signal, "search_index"); got != nil {
				t.Errorf("rendered %s.search_index = %#v, want omitted", tc.signal, got)
			}
		}
		cfg := decodeExporterConfig(t, "explicit partitionGranularity", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
		if cfg.Traces.PartitionGranularity != "DAY" || cfg.Logs.PartitionGranularity != "HOUR" || cfg.Metrics.PartitionGranularity != "HOUR" {
			t.Errorf("decoded partition_granularity = (%q, %q, %q), want (DAY, HOUR, HOUR)",
				cfg.Traces.PartitionGranularity, cfg.Logs.PartitionGranularity, cfg.Metrics.PartitionGranularity)
		}
	})

	t.Run("explicit clustering override renders and decodes", func(t *testing.T) {
		doc := helmCollectorConfig(t, map[string]any{
			"bigquery": map[string]any{
				"logs": map[string]any{"clustering": []any{"service_name", "trace_id"}},
			},
		})
		if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "logs", "clustering"); !reflect.DeepEqual(got, []any{"service_name", "trace_id"}) {
			t.Errorf("rendered logs.clustering = %#v, want [service_name trace_id]", got)
		}
		if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "logs", "partition_granularity"); got != nil {
			t.Errorf("rendered logs.partition_granularity = %#v, want omitted", got)
		}
		cfg := decodeExporterConfig(t, "explicit clustering", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
		if !slices.Equal(cfg.Logs.Clustering, []string{"service_name", "trace_id"}) {
			t.Errorf("decoded Logs.Clustering = %v, want [service_name trace_id]", cfg.Logs.Clustering)
		}
	})

	t.Run("explicit searchIndex columns only omits analyzer and keeps Go default", func(t *testing.T) {
		doc := helmCollectorConfig(t, map[string]any{
			"bigquery": map[string]any{
				"traces": map[string]any{
					"searchIndex": map[string]any{
						"columns": []any{"trace_id", "span_id"},
					},
				},
			},
		})
		if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "traces", "search_index", "columns"); !reflect.DeepEqual(got, []any{"trace_id", "span_id"}) {
			t.Errorf("rendered traces.search_index.columns = %#v, want [trace_id span_id]", got)
		}
		if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "traces", "search_index", "analyzer"); got != nil {
			t.Errorf("rendered traces.search_index.analyzer = %#v, want omitted", got)
		}
		cfg := decodeExporterConfig(t, "searchIndex columns only", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
		if !slices.Equal(cfg.Traces.SearchIndex.Columns, []string{"trace_id", "span_id"}) || cfg.Traces.SearchIndex.Analyzer != schema.SearchAnalyzerNoOp {
			t.Errorf("decoded Traces.SearchIndex = %+v, want columns [trace_id span_id] and analyzer %q",
				cfg.Traces.SearchIndex, schema.SearchAnalyzerNoOp)
		}
	})

	t.Run("explicit searchIndex analyzer only omits columns and decodes", func(t *testing.T) {
		doc := helmCollectorConfig(t, map[string]any{
			"bigquery": map[string]any{
				"logs": map[string]any{
					"searchIndex": map[string]any{
						"analyzer": "LOG_ANALYZER",
					},
				},
			},
		})
		if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "logs", "search_index", "analyzer"); got != "LOG_ANALYZER" {
			t.Errorf("rendered logs.search_index.analyzer = %#v, want LOG_ANALYZER", got)
		}
		if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "logs", "search_index", "columns"); got != nil {
			t.Errorf("rendered logs.search_index.columns = %#v, want omitted", got)
		}
		cfg := decodeExporterConfig(t, "searchIndex analyzer only", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
		if cfg.Logs.SearchIndex.Analyzer != "LOG_ANALYZER" || len(cfg.Logs.SearchIndex.Columns) != 0 {
			t.Errorf("decoded Logs.SearchIndex = %+v, want LOG_ANALYZER with empty columns", cfg.Logs.SearchIndex)
		}
	})

	t.Run("explicit searchIndex NO_OP_ANALYZER renders when set", func(t *testing.T) {
		doc := helmCollectorConfig(t, map[string]any{
			"bigquery": map[string]any{
				"metrics": map[string]any{
					"searchIndex": map[string]any{
						"columns":  []any{"ALL COLUMNS"},
						"analyzer": "NO_OP_ANALYZER",
					},
				},
			},
		})
		if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "metrics", "search_index", "columns"); !reflect.DeepEqual(got, []any{"ALL COLUMNS"}) {
			t.Errorf("rendered metrics.search_index.columns = %#v, want [ALL COLUMNS]", got)
		}
		if got := testsupport.YAMLPath(doc, "exporters", "bigquery", "metrics", "search_index", "analyzer"); got != "NO_OP_ANALYZER" {
			t.Errorf("rendered metrics.search_index.analyzer = %#v, want NO_OP_ANALYZER", got)
		}
		cfg := decodeExporterConfig(t, "searchIndex explicit NO_OP_ANALYZER", exporterBlock(t, confmap.NewFromStringMap(doc), "bigquery"))
		if !slices.Equal(cfg.Metrics.SearchIndex.Columns, []string{"ALL COLUMNS"}) || cfg.Metrics.SearchIndex.Analyzer != "NO_OP_ANALYZER" {
			t.Errorf("decoded Metrics.SearchIndex = %+v, want [ALL COLUMNS] with NO_OP_ANALYZER", cfg.Metrics.SearchIndex)
		}
	})
}

// The Terraform module provisions the tables the collector would otherwise
// create, so each retention variable defaults to what the exporter applies
// when it creates that table, and a number of days becomes the partition
// expiration the exporter sets for that many days. One partition filter
// variable covers all four tables, so it defaults to what the exporter
// applies to each of them.
func TestTerraformRetentionMatchesExporter(t *testing.T) {
	cfg := bigqueryexporter.CreateDefaultConfig().(*bigqueryexporter.Config)
	vars := testsupport.ReadRepoText(t, "deploy/terraform/variables.tf")
	defaultOf := func(variable string) string {
		t.Helper()
		block := testsupport.TerraformBlock(vars, `variable "`+variable+`"`)
		if block == "" {
			t.Fatalf("variables.tf declares no %s", variable)
		}
		return testsupport.FirstCapture(`(?m)^  default\s+=\s+(.+)$`, block)
	}
	for table, days := range map[string]int{
		"otel_spans":      cfg.Traces.PartitionExpirationDays,
		"otel_logs":       cfg.Logs.PartitionExpirationDays,
		"otel_metrics":    cfg.Metrics.PartitionExpirationDays,
		"otel_quarantine": cfg.Quarantine.PartitionExpirationDays,
	} {
		variable := terraformExpirationVariables[table]
		if got := defaultOf(variable); got != strconv.Itoa(days) {
			t.Errorf("variables.tf %s defaults to %s, but the exporter creates %s with %d", variable, got, table, days)
		}
	}
	for table, required := range map[string]bool{
		"otel_spans":      cfg.Traces.RequirePartitionFilter,
		"otel_logs":       cfg.Logs.RequirePartitionFilter,
		"otel_metrics":    cfg.Metrics.RequirePartitionFilter,
		"otel_quarantine": cfg.Quarantine.RequirePartitionFilter,
	} {
		if got := defaultOf("require_partition_filter"); got != strconv.FormatBool(required) {
			t.Errorf("variables.tf require_partition_filter defaults to %s, but the exporter creates %s with %t", got, table, required)
		}
	}

	// exporterExpiration is the partition expiration the exporter gives a
	// table it creates with partition_expiration_days set to days.
	exporterExpiration := func(table string, days int) time.Duration {
		t.Helper()
		opts := schema.DestinationOptions{PartitionExpirationDays: days}
		if table == "otel_quarantine" {
			md, err := schema.QuarantineDestinationMetadataWithOptions(opts)
			if err != nil {
				t.Fatal(err)
			}
			return md.TimePartitioning.Expiration
		}
		in := schema.SpansTableSchema()
		switch table {
		case "otel_logs":
			in = schema.LogsTableSchema()
		case "otel_metrics":
			in = schema.MetricsTableSchema()
		}
		md, _, err := schema.DestinationMetadataWithOptions(in, "my-project", "otel", table, opts)
		if err != nil {
			t.Fatal(err)
		}
		return md.TimePartitioning.Expiration
	}
	mainTF := testsupport.ReadRepoText(t, "deploy/terraform/main.tf")
	for table, variable := range terraformExpirationVariables {
		perDay, err := strconv.ParseInt(testsupport.FirstCapture(`var\.`+variable+` \* ([0-9]+) : null`, mainTF), 10, 64)
		if err != nil {
			t.Fatalf("main.tf does not convert %s to milliseconds: %v", variable, err)
		}
		for _, days := range []int{0, 1, 30, 400} {
			if got, want := time.Duration(int64(days)*perDay)*time.Millisecond, exporterExpiration(table, days); got != want {
				t.Errorf("%s = %d expires %s partitions after %v, but the exporter expires them after %v",
					variable, days, table, got, want)
			}
		}
	}
}

var terraformViewHeredocRE = regexp.MustCompile(`(?s)query\s*=\s*<<-?EOT\n(.*?)\n\s*EOT`)

var terraformViewReplacer = strings.NewReplacer(
	"${var.project_id}", "p",
	"${google_bigquery_dataset.otel.dataset_id}", "d",
	"${google_bigquery_table.otel_logs.table_id}", "otel_logs",
	"${google_bigquery_table.otel_spans_dedup.table_id}", "otel_spans_dedup",
	"${google_bigquery_table.otel_logs_dedup.table_id}", "otel_logs_dedup",
	"${google_bigquery_table.otel_metrics_dedup.table_id}", "otel_metrics_dedup",
	"${google_bigquery_table.v_gen_ai_spans.table_id}", "v_gen_ai_spans",
	"${google_bigquery_table.v_gen_ai_metrics.table_id}", "v_gen_ai_metrics",
	"${google_bigquery_table.v_mcp_spans.table_id}", "v_mcp_spans",
)

func normalizeCompanionViewSQL(sql string) string {
	var lines []string
	for _, line := range strings.Split(sql, "\n") {
		line, _, _ = strings.Cut(line, "--")
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			lines = append(lines, trimmed)
		}
	}
	collapsed := strings.Join(strings.Fields(strings.Join(lines, " ")), " ")
	collapsed = strings.ReplaceAll(collapsed, "( ", "(")
	collapsed = strings.ReplaceAll(collapsed, " )", ")")
	return collapsed
}

// Each companion view in deploy/terraform/main.tf must match the SQL query the
// exporter creates via internal/schema, so a view change in one place cannot
// drift from the other.
func TestTerraformCompanionViewsMatchExporter(t *testing.T) {
	mainTF := testsupport.ReadRepoText(t, "deploy/terraform/main.tf")
	for _, tc := range []struct {
		resource string
		query    string
		args     []any
	}{
		{schema.SpansAsAllSpansViewName, schema.SpansAsAllSpansViewQuery, []any{"p", "d", "otel_spans"}},
		{schema.LogsAsAllLogsViewName, schema.LogsAsAllLogsViewQuery, []any{"p", "d", "otel_logs"}},
		{schema.GenAISpansViewName, schema.GenAISpansViewQuery, []any{"p", "d", "otel_spans"}},
		{schema.GenAILogsViewName, schema.GenAILogsViewQuery, []any{"p", "d", "otel_logs", "otel_spans"}},
		{schema.GenAIMetricsViewName, schema.GenAIMetricsViewQuery, []any{"p", "d", "otel_metrics"}},
		{schema.GenAIMetricExemplarsViewName, schema.GenAIMetricExemplarsViewQuery, []any{"p", "d", "otel_spans"}},
		{schema.GenAIModelCostsViewName, schema.GenAIModelCostsViewQuery, []any{"p", "d"}},
		{schema.GenAISessionsViewName, schema.GenAISessionsViewQuery, []any{"p", "d"}},
		{schema.GenAIToolUsageViewName, schema.GenAIToolUsageViewQuery, []any{"p", "d"}},
		{schema.GenAIAgentTrajectoryViewName, schema.GenAIAgentTrajectoryViewQuery, []any{"p", "d"}},
		{schema.MCPSpansViewName, schema.MCPSpansViewQuery, []any{"p", "d", "otel_spans"}},
		{schema.MCPToolUsageViewName, schema.MCPToolUsageViewQuery, []any{"p", "d"}},
	} {
		t.Run(tc.resource, func(t *testing.T) {
			block := testsupport.TerraformBlock(mainTF, `resource "google_bigquery_table" "`+tc.resource+`"`)
			if block == "" {
				t.Fatalf("deploy/terraform/main.tf has no google_bigquery_table.%s resource", tc.resource)
			}
			m := terraformViewHeredocRE.FindStringSubmatch(block)
			if m == nil {
				t.Fatalf("google_bigquery_table.%s has no <<EOT or <<-EOT view query heredoc", tc.resource)
			}
			tfQuery := terraformViewReplacer.Replace(m[1])
			if i := strings.Index(tfQuery, "${"); i >= 0 {
				t.Fatalf("google_bigquery_table.%s contains an unexpected Terraform interpolation near %q",
					tc.resource, tfQuery[i:min(len(tfQuery), i+60)])
			}
			got := normalizeCompanionViewSQL(tfQuery)
			want := normalizeCompanionViewSQL(fmt.Sprintf(tc.query, tc.args...))
			if got != want {
				t.Errorf("Terraform view %s SQL does not match exporter view SQL:\n--- terraform ---\n%s\n--- exporter ---\n%s",
					tc.resource, got, want)
			}
		})
	}
}

// Strict Collector v0.166.0 service.telemetry schema (matching
// go.opentelemetry.io/collector/service/telemetry/otelconftelemetry +
// go.opentelemetry.io/contrib/otelconf/v0.3.0) decoded via confmap so unknown
// or deprecated v0.2.0 keys (such as metrics.address) fail closed without
// expanding go.mod dependencies.
type strictCollectorTelemetryConfig struct {
	Logs struct {
		Level             string         `mapstructure:"level"`
		Encoding          string         `mapstructure:"encoding"`
		Development       bool           `mapstructure:"development"`
		DisableCaller     bool           `mapstructure:"disable_caller"`
		DisableStacktrace bool           `mapstructure:"disable_stacktrace"`
		OutputPaths       []string       `mapstructure:"output_paths"`
		ErrorOutputPaths  []string       `mapstructure:"error_output_paths"`
		InitialFields     map[string]any `mapstructure:"initial_fields"`
	} `mapstructure:"logs"`
	Metrics struct {
		Level   string                        `mapstructure:"level"`
		Readers []strictCollectorMetricReader `mapstructure:"readers"`
	} `mapstructure:"metrics"`
}

type strictCollectorMetricReader struct {
	Pull *struct {
		Exporter struct {
			Prometheus *strictPrometheusReaderConfig `mapstructure:"prometheus"`
		} `mapstructure:"exporter"`
	} `mapstructure:"pull"`
}

type strictPrometheusReaderConfig struct {
	Host              *string `mapstructure:"host"`
	Port              *int    `mapstructure:"port"`
	WithoutScopeInfo  *bool   `mapstructure:"without_scope_info"`
	WithoutUnits      *bool   `mapstructure:"without_units"`
	WithoutTypeSuffix *bool   `mapstructure:"without_type_suffix"`
}

func decodeCollectorTelemetryConfig(t *testing.T, name string, collectorDoc map[string]any) *strictCollectorTelemetryConfig {
	t.Helper()
	rawTelem, ok := testsupport.YAMLPath(collectorDoc, "service", "telemetry").(map[string]any)
	if !ok || rawTelem == nil {
		t.Fatalf("%s has no service.telemetry mapping", name)
	}
	cfg := &strictCollectorTelemetryConfig{}
	cfg.Metrics.Level = "normal"
	if err := confmap.NewFromStringMap(rawTelem).Unmarshal(cfg); err != nil {
		t.Fatalf("%s: service.telemetry failed strict Collector v0.166.0 confmap decode: %v", name, err)
	}
	level := strings.ToLower(strings.TrimSpace(cfg.Metrics.Level))
	if !slices.Contains([]string{"none", "basic", "normal", "detailed"}, level) {
		t.Fatalf("%s: invalid service.telemetry.metrics.level %q", name, cfg.Metrics.Level)
	}
	if level != "none" && len(cfg.Metrics.Readers) == 0 {
		t.Fatalf("%s: service.telemetry.metrics.readers must be configured when metrics.level (%q) != none (otherwise Collector v0.166.0 binds localhost:8888)", name, cfg.Metrics.Level)
	}
	return cfg
}

func assertPrometheusPullReader(t *testing.T, name string, collectorDoc map[string]any, wantHost string, wantPort int) {
	t.Helper()
	cfg := decodeCollectorTelemetryConfig(t, name, collectorDoc)
	if strings.EqualFold(strings.TrimSpace(cfg.Metrics.Level), "none") {
		t.Fatalf("%s decoded Metrics.Level = none, want active metrics reader", name)
	}
	if len(cfg.Metrics.Readers) != 1 || cfg.Metrics.Readers[0].Pull == nil || cfg.Metrics.Readers[0].Pull.Exporter.Prometheus == nil {
		t.Fatalf("%s decoded Metrics.Readers = %+v, want 1 Prometheus pull reader", name, cfg.Metrics.Readers)
	}
	prom := cfg.Metrics.Readers[0].Pull.Exporter.Prometheus
	if prom.Host == nil || *prom.Host != wantHost {
		t.Errorf("%s Prometheus reader host = %v, want %q", name, prom.Host, wantHost)
	}
	if prom.Port == nil || *prom.Port != wantPort {
		t.Errorf("%s Prometheus reader port = %v, want %d", name, prom.Port, wantPort)
	}
	// If any Prometheus translation flag is explicitly set, it must remain true
	// (otelconftelemetry v0.166.0 defaults nil flags to true via applyPrometheusDefaults)
	// so metric names match hpa.yaml and collector-self-telemetry.json.
	for flagName, ptr := range map[string]*bool{
		"without_scope_info":  prom.WithoutScopeInfo,
		"without_units":       prom.WithoutUnits,
		"without_type_suffix": prom.WithoutTypeSuffix,
	} {
		if ptr != nil && !*ptr {
			t.Errorf("%s sets %s=false, which alters Prometheus metric names expected by HPA and Grafana dashboards", name, flagName)
		}
	}
}

func parseMultiDocYAML(t *testing.T, name, manifest string) []map[string]any {
	t.Helper()
	dec := yaml.NewDecoder(strings.NewReader(manifest))
	var docs []map[string]any
	for {
		var doc map[string]any
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("%s: decoding YAML document %d: %v\n%s", name, len(docs)+1, err, manifest)
		}
		if len(doc) > 0 {
			docs = append(docs, doc)
		}
	}
	return docs
}

func findPortEntry(ports []any, portName string) (map[string]any, bool) {
	for _, p := range ports {
		m, ok := p.(map[string]any)
		if ok && m["name"] == portName {
			return m, true
		}
	}
	return nil, false
}

func TestCollectorSelfTelemetryAndHeadlessService(t *testing.T) {
	t.Run("example configs and docker-compose expose self-telemetry on 8888", func(t *testing.T) {
		assertPrometheusPullReader(t, "example/otel-collector-config.yml", exampleCollectorConfig(t), "0.0.0.0", 8888)

		const hvPath = "example/otel-collector-high-volume-logs.yaml"
		hvDoc := testsupport.ParseYAMLMap(t, hvPath, expandDeployEnv(t, hvPath, testsupport.ReadRepoText(t, hvPath)))
		assertPrometheusPullReader(t, hvPath, hvDoc, "0.0.0.0", 8888)

		var compose struct {
			Services map[string]struct {
				Ports []string `yaml:"ports"`
			} `yaml:"services"`
		}
		if err := yaml.Unmarshal([]byte(testsupport.ReadRepoText(t, "example/docker-compose.yml")), &compose); err != nil {
			t.Fatalf("parsing example/docker-compose.yml: %v", err)
		}
		ports := compose.Services["otelcollector"].Ports
		if !slices.Contains(ports, "127.0.0.1:8888:8888") {
			t.Errorf("example/docker-compose.yml ports = %v, want loopback-bound 127.0.0.1:8888:8888", ports)
		}
	})

	t.Run("Helm default Deployment binds 0.0.0.0:8888 and exposes metrics on ClusterIP Service", func(t *testing.T) {
		values := helmValues(t, nil)
		cmDoc := helmCollectorConfigWithValues(t, values)
		assertPrometheusPullReader(t, "default Helm configmap.yaml", cmDoc, "0.0.0.0", 8888)

		deployDoc := testsupport.ParseYAMLMap(t, "default deployment.yaml", renderHelmTemplateWithValues(t, "deployment.yaml", values))
		if got := deployDoc["kind"]; got != "Deployment" {
			t.Fatalf("kind = %v, want Deployment", got)
		}
		if got := testsupport.YAMLPath(deployDoc, "spec", "serviceName"); got != nil {
			t.Errorf("Deployment must not set spec.serviceName, got %v", got)
		}
		containers, _ := testsupport.YAMLPath(deployDoc, "spec", "template", "spec", "containers").([]any)
		if len(containers) != 1 {
			t.Fatalf("containers = %d, want 1", len(containers))
		}
		cPorts, _ := testsupport.YAMLPath(containers[0], "ports").([]any)
		if mp, ok := findPortEntry(cPorts, "metrics"); !ok || mp["containerPort"] != 8888 {
			t.Errorf("Deployment container metrics port = %v (found=%v), want containerPort 8888", mp, ok)
		}

		svcDocs := parseMultiDocYAML(t, "default service.yaml", renderHelmTemplateWithValues(t, "service.yaml", values))
		if len(svcDocs) != 1 {
			t.Fatalf("default service.yaml rendered %d Services, want 1 ClusterIP Service", len(svcDocs))
		}
		if got := testsupport.YAMLPath(svcDocs[0], "spec", "type"); got != "ClusterIP" {
			t.Errorf("primary Service spec.type = %v, want ClusterIP", got)
		}
		if comp := testsupport.YAMLPath(svcDocs[0], "metadata", "labels", "app.kubernetes.io/component"); comp != "collector" {
			t.Errorf("primary Service app.kubernetes.io/component = %v, want collector", comp)
		}
		sPorts, _ := testsupport.YAMLPath(svcDocs[0], "spec", "ports").([]any)
		if mp, ok := findPortEntry(sPorts, "metrics"); !ok || mp["port"] != 8888 || mp["targetPort"] != "metrics" {
			t.Errorf("primary Service metrics port = %v (found=%v), want port=8888 targetPort=metrics", mp, ok)
		}
	})

	t.Run("Helm StatefulSet (persistentQueue and values-high-volume-logs) wires dedicated headless Service", func(t *testing.T) {
		preset := testsupport.ParseYAMLMap(t, helmChartDir+"/values-high-volume-logs.yaml", testsupport.ReadRepoText(t, helmChartDir+"/values-high-volume-logs.yaml"))
		values := helmValues(t, preset)

		cmDoc := helmCollectorConfigWithValues(t, values)
		assertPrometheusPullReader(t, "high-volume Helm configmap.yaml", cmDoc, "0.0.0.0", 8888)

		stsDoc := testsupport.ParseYAMLMap(t, "statefulset deployment.yaml", renderHelmTemplateWithValues(t, "deployment.yaml", values))
		if got := stsDoc["kind"]; got != "StatefulSet" {
			t.Fatalf("kind = %v, want StatefulSet", got)
		}
		if got := testsupport.YAMLPath(stsDoc, "spec", "serviceName"); got != "bq-otel-headless" {
			t.Fatalf("StatefulSet spec.serviceName = %v, want bq-otel-headless", got)
		}
		stsSelector := testsupport.YAMLPath(stsDoc, "spec", "selector", "matchLabels")

		svcDocs := parseMultiDocYAML(t, "statefulset service.yaml", renderHelmTemplateWithValues(t, "service.yaml", values))
		if len(svcDocs) != 2 {
			t.Fatalf("StatefulSet service.yaml rendered %d Services, want 2 (ClusterIP + headless)", len(svcDocs))
		}
		if name := testsupport.YAMLPath(svcDocs[0], "metadata", "name"); name != "bq-otel" {
			t.Errorf("first Service name = %v, want bq-otel", name)
		}
		if typ := testsupport.YAMLPath(svcDocs[0], "spec", "type"); typ != "ClusterIP" {
			t.Errorf("first Service spec.type = %v, want ClusterIP", typ)
		}
		if comp := testsupport.YAMLPath(svcDocs[0], "metadata", "labels", "app.kubernetes.io/component"); comp != "collector" {
			t.Errorf("first Service app.kubernetes.io/component = %v, want collector", comp)
		}

		headless := svcDocs[1]
		if name := testsupport.YAMLPath(headless, "metadata", "name"); name != "bq-otel-headless" {
			t.Errorf("headless Service metadata.name = %v, want bq-otel-headless", name)
		}
		if comp := testsupport.YAMLPath(headless, "metadata", "labels", "app.kubernetes.io/component"); comp != "headless" {
			t.Errorf("headless Service app.kubernetes.io/component = %v, want headless", comp)
		}
		if cip := testsupport.YAMLPath(headless, "spec", "clusterIP"); cip != "None" {
			t.Errorf("headless Service spec.clusterIP = %v, want None", cip)
		}
		if typ := testsupport.YAMLPath(headless, "spec", "type"); typ != nil && typ != "ClusterIP" {
			t.Errorf("headless Service spec.type = %v, want omitted or ClusterIP", typ)
		}
		if sel := testsupport.YAMLPath(headless, "spec", "selector"); !reflect.DeepEqual(sel, stsSelector) {
			t.Errorf("headless Service selector = %v, want matching StatefulSet selector %v", sel, stsSelector)
		}
		for i, svc := range svcDocs {
			sPorts, _ := testsupport.YAMLPath(svc, "spec", "ports").([]any)
			if mp, ok := findPortEntry(sPorts, "metrics"); !ok || mp["port"] != 8888 || mp["targetPort"] != "metrics" {
				t.Errorf("Service[%d] metrics port = %v (found=%v), want port=8888 targetPort=metrics", i, mp, ok)
			}
		}
	})

	t.Run("Helm StatefulSet upgrade compatibility preserves existing serviceName and omits duplicate Service", func(t *testing.T) {
		legacyLookup := func(apiVersion, kind, namespace, name string) map[string]any {
			if apiVersion == "apps/v1" && kind == "StatefulSet" && namespace == "observability" && name == "bq-otel" {
				return map[string]any{
					"spec": map[string]any{"serviceName": "bq-otel"},
				}
			}
			return nil
		}

		// Live helm upgrade with default persistentQueue.serviceName="" preserves
		// existing StatefulSet.spec.serviceName via lookup and avoids emitting a
		// duplicate Service with name bq-otel.
		upgradeValues := helmValues(t, map[string]any{
			"persistentQueue": map[string]any{"enabled": true},
		})
		stsRaw, err := renderHelmTemplateWithLookupErr(t, "deployment.yaml", upgradeValues, legacyLookup)
		if err != nil {
			t.Fatalf("rendering deployment.yaml with legacy lookup: %v", err)
		}
		stsDoc := testsupport.ParseYAMLMap(t, "upgrade deployment.yaml", stsRaw)
		if got := testsupport.YAMLPath(stsDoc, "spec", "serviceName"); got != "bq-otel" {
			t.Fatalf("lookup-upgraded StatefulSet spec.serviceName = %v, want bq-otel", got)
		}
		svcRaw, err := renderHelmTemplateWithLookupErr(t, "service.yaml", upgradeValues, legacyLookup)
		if err != nil {
			t.Fatalf("rendering service.yaml with legacy lookup: %v", err)
		}
		svcDocs := parseMultiDocYAML(t, "upgrade service.yaml", svcRaw)
		if len(svcDocs) != 1 {
			t.Fatalf("lookup-upgraded service.yaml rendered %d Services, want 1 ClusterIP Service (no duplicate)", len(svcDocs))
		}
		if comp := testsupport.YAMLPath(svcDocs[0], "metadata", "labels", "app.kubernetes.io/component"); comp != "collector" {
			t.Errorf("lookup-upgraded Service app.kubernetes.io/component = %v, want collector", comp)
		}

		// Explicit persistentQueue.serviceName=<release> for GitOps / offline helm template.
		pinnedValues := helmValues(t, map[string]any{
			"persistentQueue": map[string]any{
				"enabled":     true,
				"serviceName": "bq-otel",
			},
		})
		pinnedSts := testsupport.ParseYAMLMap(t, "pinned deployment.yaml", renderHelmTemplateWithValues(t, "deployment.yaml", pinnedValues))
		if got := testsupport.YAMLPath(pinnedSts, "spec", "serviceName"); got != "bq-otel" {
			t.Fatalf("pinned StatefulSet spec.serviceName = %v, want bq-otel", got)
		}
		pinnedSvcs := parseMultiDocYAML(t, "pinned service.yaml", renderHelmTemplateWithValues(t, "service.yaml", pinnedValues))
		if len(pinnedSvcs) != 1 {
			t.Fatalf("pinned service.yaml rendered %d Services, want 1 ClusterIP Service (no duplicate)", len(pinnedSvcs))
		}

		// Explicit custom DNS-1123 serviceName overrides lookup and names the headless Service.
		customValues := helmValues(t, map[string]any{
			"persistentQueue": map[string]any{
				"enabled":     true,
				"serviceName": "my-headless",
			},
		})
		customStsRaw, err := renderHelmTemplateWithLookupErr(t, "deployment.yaml", customValues, legacyLookup)
		if err != nil {
			t.Fatalf("rendering deployment.yaml with custom serviceName: %v", err)
		}
		customSts := testsupport.ParseYAMLMap(t, "custom deployment.yaml", customStsRaw)
		if got := testsupport.YAMLPath(customSts, "spec", "serviceName"); got != "my-headless" {
			t.Fatalf("custom StatefulSet spec.serviceName = %v, want my-headless", got)
		}
		customSvcRaw, err := renderHelmTemplateWithLookupErr(t, "service.yaml", customValues, legacyLookup)
		if err != nil {
			t.Fatalf("rendering service.yaml with custom serviceName: %v", err)
		}
		customSvcs := parseMultiDocYAML(t, "custom service.yaml", customSvcRaw)
		if len(customSvcs) != 2 {
			t.Fatalf("custom service.yaml rendered %d Services, want 2", len(customSvcs))
		}
		if name := testsupport.YAMLPath(customSvcs[1], "metadata", "name"); name != "my-headless" {
			t.Errorf("custom headless Service name = %v, want my-headless", name)
		}
		if comp := testsupport.YAMLPath(customSvcs[1], "metadata", "labels", "app.kubernetes.io/component"); comp != "headless" {
			t.Errorf("custom headless Service app.kubernetes.io/component = %v, want headless", comp)
		}

		// Invalid DNS-1123 labels must fail closed.
		for _, badName := range []string{"Bad_Name!", "-leading", "trailing-", "has.dot", strings.Repeat("a", 64)} {
			badValues := helmValues(t, map[string]any{
				"persistentQueue": map[string]any{
					"enabled":     true,
					"serviceName": badName,
				},
			})
			for _, tmpl := range []string{"deployment.yaml", "service.yaml"} {
				_, err := renderHelmTemplateWithValuesErr(t, tmpl, badValues)
				if err == nil || !strings.Contains(err.Error(), "valid DNS-1123 label") {
					t.Errorf("negative control failed: %s with persistentQueue.serviceName=%q returned %v, want DNS-1123 error", tmpl, badName, err)
				}
			}
		}
	})

	t.Run("custom port override, port collision guards, disabled metrics, and HPA pod-metrics guard", func(t *testing.T) {
		customPortValues := helmValues(t, map[string]any{
			"persistentQueue": map[string]any{"enabled": true},
			"telemetry": map[string]any{
				"metrics": map[string]any{"port": int64(9090)},
			},
		})
		assertPrometheusPullReader(t, "custom port 9090 configmap.yaml", helmCollectorConfigWithValues(t, customPortValues), "0.0.0.0", 9090)
		svcDocs := parseMultiDocYAML(t, "custom port service.yaml", renderHelmTemplateWithValues(t, "service.yaml", customPortValues))
		for i, svc := range svcDocs {
			sPorts, _ := testsupport.YAMLPath(svc, "spec", "ports").([]any)
			if mp, ok := findPortEntry(sPorts, "metrics"); !ok || mp["port"] != 9090 {
				t.Errorf("Service[%d] custom metrics port = %v (found=%v), want 9090", i, mp, ok)
			}
		}

		for _, badPort := range []any{int64(0), int64(-1), int64(70000), "abc", "8888.5"} {
			badValues := helmValues(t, map[string]any{
				"telemetry": map[string]any{"metrics": map[string]any{"port": badPort}},
			})
			for _, tmpl := range []string{"configmap.yaml", "deployment.yaml", "service.yaml"} {
				if _, err := renderHelmTemplateWithValuesErr(t, tmpl, badValues); err == nil {
					t.Errorf("negative control failed: %s accepted invalid telemetry.metrics.port=%v", tmpl, badPort)
				}
			}
		}

		// Port collisions with OTLP gRPC, OTLP HTTP, and active healthCheck must fail closed.
		for _, tc := range []struct {
			name      string
			overrides map[string]any
			wantErr   string
		}{
			{
				name:      "collides with default receivers.grpc.port",
				overrides: map[string]any{"telemetry": map[string]any{"metrics": map[string]any{"port": int64(4317)}}},
				wantErr:   "receivers.grpc.port",
			},
			{
				name:      "collides with default receivers.http.port",
				overrides: map[string]any{"telemetry": map[string]any{"metrics": map[string]any{"port": int64(4318)}}},
				wantErr:   "receivers.http.port",
			},
			{
				name:      "collides with default active healthCheck.port",
				overrides: map[string]any{"telemetry": map[string]any{"metrics": map[string]any{"port": int64(13133)}}},
				wantErr:   "healthCheck.port",
			},
			{
				name: "collides with custom active healthCheck.port",
				overrides: map[string]any{
					"healthCheck": map[string]any{"enabled": true, "port": int64(19999)},
					"telemetry":   map[string]any{"metrics": map[string]any{"port": int64(19999)}},
				},
				wantErr: "healthCheck.port",
			},
		} {
			badValues := helmValues(t, tc.overrides)
			for _, tmpl := range []string{"configmap.yaml", "deployment.yaml", "service.yaml"} {
				_, err := renderHelmTemplateWithValuesErr(t, tmpl, badValues)
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("negative control %s: %s returned %v, want error containing %q", tc.name, tmpl, err, tc.wantErr)
				}
			}
		}

		// Port 13133 is allowed when healthCheck is disabled.
		healthDisabledValues := helmValues(t, map[string]any{
			"healthCheck": map[string]any{"enabled": false},
			"telemetry":   map[string]any{"metrics": map[string]any{"port": int64(13133)}},
		})
		assertPrometheusPullReader(t, "healthCheck disabled port 13133", helmCollectorConfigWithValues(t, healthDisabledValues), "0.0.0.0", 13133)

		// Invalid non-boolean telemetry.metrics.enabled strings must fail closed.
		for _, badEnabled := range []any{"yes", "off", "0", "fals"} {
			badValues := helmValues(t, map[string]any{
				"telemetry": map[string]any{"metrics": map[string]any{"enabled": badEnabled}},
			})
			for _, tmpl := range []string{"configmap.yaml", "deployment.yaml", "service.yaml", "hpa.yaml"} {
				_, err := renderHelmTemplateWithValuesErr(t, tmpl, badValues)
				if err == nil || !strings.Contains(err.Error(), "must be a boolean") {
					t.Errorf("negative control failed: %s accepted telemetry.metrics.enabled=%q (%v)", tmpl, badEnabled, err)
				}
			}
		}

		// Missing or nil telemetry.metrics.enabled defaults to enabled (0.0.0.0:8888)
		// for `--reuse-values` compatibility.
		nilEnabledValues := helmValues(t, map[string]any{
			"telemetry": map[string]any{"metrics": map[string]any{"enabled": nil}},
		})
		assertPrometheusPullReader(t, "nil telemetry.metrics.enabled defaults to 0.0.0.0:8888", helmCollectorConfigWithValues(t, nilEnabledValues), "0.0.0.0", 8888)

		for _, offVal := range []any{false, "FALSE", "false"} {
			disabledValues := helmValues(t, map[string]any{
				"telemetry": map[string]any{
					"metrics": map[string]any{"enabled": offVal},
				},
			})
			disabledCM := helmCollectorConfigWithValues(t, disabledValues)
			decodedDisabled := decodeCollectorTelemetryConfig(t, fmt.Sprintf("disabled metrics (%v) configmap.yaml", offVal), disabledCM)
			if !strings.EqualFold(strings.TrimSpace(decodedDisabled.Metrics.Level), "none") {
				t.Errorf("disabled metrics (%v) Level = %q, want none", offVal, decodedDisabled.Metrics.Level)
			}
			disabledSvc := parseMultiDocYAML(t, fmt.Sprintf("disabled metrics (%v) service.yaml", offVal), renderHelmTemplateWithValues(t, "service.yaml", disabledValues))[0]
			sPorts, _ := testsupport.YAMLPath(disabledSvc, "spec", "ports").([]any)
			if _, found := findPortEntry(sPorts, "metrics"); found {
				t.Errorf("disabled telemetry.metrics (%v) still exposed metrics port on Service: %v", offVal, sPorts)
			}
		}

		// HPA with custom pod metrics must fail closed when telemetry.metrics.enabled is false.
		hpaWithDisabledTelemetry := helmValues(t, map[string]any{
			"telemetry": map[string]any{"metrics": map[string]any{"enabled": false}},
			"autoscaling": map[string]any{
				"enabled":          true,
				"queueDepthMetric": map[string]any{"enabled": true},
			},
		})
		if _, err := renderHelmTemplateWithValuesErr(t, "hpa.yaml", hpaWithDisabledTelemetry); err == nil {
			t.Error("negative control failed: hpa.yaml allowed queueDepthMetric.enabled=true when telemetry.metrics.enabled=false")
		}
	})

	t.Run("deploy/README.md documents StatefulSet upgrade paths and Prometheus component selector", func(t *testing.T) {
		readme := testsupport.ReadRepoText(t, "deploy/README.md")
		for _, want := range []string{
			"persistentQueue.serviceName",
			"--cascade=orphan",
			"app.kubernetes.io/component: collector",
		} {
			if !strings.Contains(readme, want) {
				t.Errorf("deploy/README.md is missing required operator guidance %q", want)
			}
		}
	})
}
