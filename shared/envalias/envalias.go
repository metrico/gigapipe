// Package envalias lets deployments configure gigapipe with GIGAPIPE_-prefixed
// environment variables while the configuration layer still reads the older
// QRYN_ and CLOKI_ names.
//
// Two separate consumers read those older names, which is why this is done by
// rewriting the environment rather than by changing each call site:
//
//   - cloki-config binds every config-file key to an environment variable
//     through viper, using the prefix in Setting.EnvPrefix (default "QRYN").
//     Viper supports exactly one prefix, so the new names cannot simply be
//     added alongside the old ones.
//   - a handful of call sites in this repository read specific names directly
//     with os.Getenv: the basic-auth credentials in cmd, the ruler settings in
//     ruler/router, and the writer's log-file overrides.
//
// Apply covers both by giving the old names the value of the new ones before
// anything reads either.
package envalias

import (
	"fmt"
	"os"
	"sort"
	"strings"
)

// Prefix is the prefix new deployments should use.
const Prefix = "GIGAPIPE_"

// irregular maps GIGAPIPE_ names whose legacy names do not follow GIGAPIPE_X -> QRYN_X;
// Apply sets every listed name.
var irregular = map[string][]string{
	"GIGAPIPE_LOGIN":             {"QRYN_LOGIN", "CLOKI_LOGIN"},
	"GIGAPIPE_PASSWORD":          {"QRYN_PASSWORD", "CLOKI_PASSWORD"},
	"GIGAPIPE_APPLOGPATH":        {"CLOKIAPPLOGPATH"},
	"GIGAPIPE_APPLOGNAME":        {"CLOKIAPPLOGNAME"},
	"GIGAPIPE_METRICS_RAW_DAYS":  {"METRICS_RAW_DAYS"},
	"GIGAPIPE_METRICS_5M_DAYS":   {"METRICS_5M_DAYS"},
	"GIGAPIPE_METRICS_1H_DAYS":   {"METRICS_1H_DAYS"},
	"GIGAPIPE_METRICS_READ_TIER": {"METRICS_READ_TIER"},
}

// replacement is what stands in for a deprecated name: the GIGAPIPE_ name that
// replaces it, or, for a setting nothing reads, what takes its place.
type replacement struct {
	name    string
	retired string
}

// deprecated lists the legacy names warned about when set without their GIGAPIPE_
// equivalent, and the retired settings.
var deprecated = map[string]replacement{
	"QRYN_LOGIN":                        {name: "GIGAPIPE_LOGIN"},
	"CLOKI_LOGIN":                       {name: "GIGAPIPE_LOGIN"},
	"QRYN_PASSWORD":                     {name: "GIGAPIPE_PASSWORD"},
	"CLOKI_PASSWORD":                    {name: "GIGAPIPE_PASSWORD"},
	"CLOKIAPPLOGPATH":                   {name: "GIGAPIPE_APPLOGPATH"},
	"CLOKIAPPLOGNAME":                   {name: "GIGAPIPE_APPLOGNAME"},
	"QRYN_RULER_ENABLED":                {name: "GIGAPIPE_RULER_ENABLED"},
	"QRYN_RULER_POLL_INTERVAL":          {name: "GIGAPIPE_RULER_POLL_INTERVAL"},
	"QRYN_RULER_MAX_LOGQL_RESULT_BYTES": {name: "GIGAPIPE_RULER_MAX_LOGQL_RESULT_BYTES"},
	"METRICS_RAW_DAYS":                  {name: "GIGAPIPE_METRICS_RAW_DAYS"},
	"METRICS_5M_DAYS":                   {name: "GIGAPIPE_METRICS_5M_DAYS"},
	"METRICS_1H_DAYS":                   {name: "GIGAPIPE_METRICS_1H_DAYS"},
	"METRICS_READ_TIER":                 {name: "GIGAPIPE_METRICS_READ_TIER"},
	"METRICS_15S_ENABLED":               {retired: "the metric retention tiers always exist"},
	"COMPAT_4_0_19":                     {retired: "nothing replaces it"},
}

// Apply copies every GIGAPIPE_ variable onto the legacy names the configuration reads, overwriting
// them, and returns deprecation warnings unlogged; with no GIGAPIPE_ variable it changes nothing.
func Apply() []string {
	warnings := deprecationWarnings()
	for _, kv := range os.Environ() {
		name, value, ok := strings.Cut(kv, "=")
		if !ok || !strings.HasPrefix(name, Prefix) {
			continue
		}
		for _, legacy := range legacyNamesFor(name) {
			// Setenv fails only on a malformed name.
			_ = os.Setenv(legacy, value)
		}
	}
	return warnings
}

// legacyNamesFor returns the legacy variables a GIGAPIPE_ name feeds.
func legacyNamesFor(name string) []string {
	if names, ok := irregular[name]; ok {
		return names
	}
	return []string{"QRYN_" + strings.TrimPrefix(name, Prefix)}
}

// deprecationWarnings reports legacy variables set without their GIGAPIPE_ equivalent,
// and retired settings that are set. It reads the environment before Apply rewrites it.
func deprecationWarnings() []string {
	var out []string
	for legacy, r := range deprecated {
		if _, set := os.LookupEnv(legacy); !set {
			continue
		}
		if r.retired != "" {
			out = append(out, fmt.Sprintf("%s has no effect; %s", legacy, r.retired))
			continue
		}
		if _, set := os.LookupEnv(r.name); set {
			continue
		}
		out = append(out, fmt.Sprintf(
			"%s is deprecated and will be removed in a future release; use %s instead",
			legacy, r.name))
	}
	sort.Strings(out)
	return out
}
