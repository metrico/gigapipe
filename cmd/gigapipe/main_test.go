package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	clconfig "github.com/metrico/cloki-config"
	"github.com/metrico/cloki-config/config"
	"github.com/metrico/qryn/v5/nestedset"
	"github.com/metrico/qryn/v5/shared/envalias"
	"github.com/metrico/qryn/v5/shared/metricretention"
	writergrpc "github.com/metrico/qryn/v5/writer/grpc"
)

// stepNames renders the boot sequence for a mode as an ordered slice of names.
func stepNames(mode string) []string {
	seq := bootSequence(mode)
	names := make([]string, len(seq))
	for i, s := range seq {
		names[i] = s.name
	}
	return names
}

// orderViolations reports every init-ordering invariant start() depends on that
// the given sequence breaks. Empty result means the order is safe.
//
// reader must precede ruler: reader.Init populates the reader registry the
// ruler binds its rule sessions to; ordering reader after ruler yields a nil
// session (the regression that shipped on alpha via #864).
func orderViolations(names []string) []string {
	writer := slices.Index(names, "writer")
	reader := slices.Index(names, "reader")
	ruler := slices.Index(names, "ruler")

	// Constraints below only apply to subsystems actually present in the mode.
	var v []string
	// The ruler's write-back uses the writer's ClickHouse client.
	if writer != -1 && ruler != -1 && writer > ruler {
		v = append(v, "writer must init before ruler")
	}
	// reader.Init populates the reader registry the ruler binds rule sessions to.
	if reader != -1 && ruler != -1 && reader > ruler {
		v = append(v, "reader must init before ruler (else the ruler binds a nil session)")
	}
	return v
}

// TestBootSequenceOrder pins the subsystem init ordering start() depends on: the
// real sequence for every combined mode must break none of the invariants.
func TestBootSequenceOrder(t *testing.T) {
	for _, mode := range []string{"all", ""} {
		t.Run("mode="+mode, func(t *testing.T) {
			names := stepNames(mode)
			if len(names) != 4 {
				t.Fatalf("mode %q expected 4 subsystems, got %v", mode, names)
			}
			if got := orderViolations(names); len(got) != 0 {
				t.Errorf("mode %q order %v violates: %v", mode, names, got)
			}
		})
	}
}

// TestBootSequenceOrderCatchesKnownRegressions guards the guard: it feeds the
// historical bad ordering through the same invariant check and asserts it is
// still detected, so the regression cannot silently return.
func TestBootSequenceOrderCatchesKnownRegressions(t *testing.T) {
	cases := []struct {
		name  string
		order []string
		want  string // substring the matching violation must contain
	}{
		{
			name:  "reader-after-ruler (alpha #864 nil session)",
			order: []string{"writer", "ruler", "reader", "view"},
			want:  "reader must init before ruler",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := orderViolations(c.order)
			if len(got) == 0 {
				t.Fatalf("order %v should have been rejected, got no violations", c.order)
			}
			if !slices.ContainsFunc(got, func(s string) bool { return strings.Contains(s, c.want) }) {
				t.Errorf("order %v: expected a violation containing %q, got %v", c.order, c.want, got)
			}
		})
	}
}

// TestBootSequenceModesScope guards the per-mode gating: the ruler only runs in
// the combined modes, and reader-only / writer-only modes stay minimal.
func TestBootSequenceModesScope(t *testing.T) {
	if got := stepNames("reader"); !slices.Equal(got, []string{"reader", "view"}) {
		t.Errorf(`mode "reader" should be [reader view], got %v`, got)
	}
	if got := stepNames("writer"); !slices.Equal(got, []string{"writer"}) {
		t.Errorf(`mode "writer" should be [writer], got %v`, got)
	}
	if slices.Contains(stepNames("reader"), "ruler") {
		t.Error(`mode "reader" must not start the ruler`)
	}
	if slices.Contains(stepNames("writer"), "ruler") {
		t.Error(`mode "writer" must not start the ruler`)
	}
}

// nopHandler stands in for the mux router in httpRoot tests. It records
// whether it was reached, so a test can assert that gRPC traffic was
// intercepted rather than passed through. It is a pointer type so the
// returned handler can also be compared by identity: func values (and so
// http.HandlerFunc) are not comparable in Go.
type nopHandler struct{ served bool }

func (h *nopHandler) ServeHTTP(http.ResponseWriter, *http.Request) { h.served = true }

// grpcRequest builds the request shape Mux dispatches on: HTTP/2 carrying a
// gRPC content type, on a real OTLP method path.
func grpcRequest() *http.Request {
	r := httptest.NewRequest(http.MethodPost,
		"/opentelemetry.proto.collector.trace.v1.TraceService/Export", http.NoBody)
	r.ProtoMajor, r.ProtoMinor, r.Proto = 2, 0, "HTTP/2.0"
	r.Header.Set("Content-Type", "application/grpc")
	return r
}

// TestServesGRPCModes pins the OTLP/gRPC receiver's mode gate to literal
// expectations. servesGRPC derives its answer from bootSequence, so asserting
// against bootSequence again would be a tautology; literals are what catch a
// change to bootSequence — a renamed step, a dropped mode — that would
// silently stop mounting the receiver on a node that ingests.
func TestServesGRPCModes(t *testing.T) {
	want := map[string]bool{
		"all": true, "writer": true, "": true,
		"reader": false, "init_only": false,
	}
	for mode, w := range want {
		if got := servesGRPC(mode); got != w {
			t.Errorf("servesGRPC(%q) = %v, want %v", mode, got, w)
		}
	}
}

// TestNestedSetNumbererModes pins which modes enter the numberer's election
// and validate its settings; a reader ignores them.
func TestNestedSetNumbererModes(t *testing.T) {
	t.Setenv(nestedset.IntervalEnv, "bogus")
	for mode, want := range map[string]bool{
		"all": true, "writer": true, "": true,
		"reader": false, "init_only": false,
	} {
		if got := bootsWriter(mode); got != want {
			t.Errorf("bootsWriter(%q) = %v, want %v", mode, got, want)
		}
		if failed := startNumbererPanics(mode); failed != want {
			t.Errorf("mode %q: an invalid interval failed start-up %v, want %v", mode, failed, want)
		}
	}
}

func startNumbererPanics(mode string) (panicked bool) {
	defer func() { panicked = recover() != nil }()
	cfg := &clconfig.ClokiConfig{Setting: &config.ClokiBaseSettingServer{}}
	cfg.Setting.SYSTEM_SETTINGS.Mode = mode
	startNestedSetNumberer(cfg)
	return false
}

// TestHTTPRootWriterModes asserts that a node which serves gRPC gets both
// halves: the dispatcher wrapping the router, and the protocol set that
// carries it. Cleartext HTTP/2 must be enabled, since gRPC rides
// prior-knowledge h2c on this port.
func TestHTTPRootWriterModes(t *testing.T) {
	for _, mode := range []string{"all", "writer", ""} {
		t.Run("mode="+mode, func(t *testing.T) {
			base := &nopHandler{}
			root, protocols := httpRoot(base, mode, writergrpc.Options{})
			root.ServeHTTP(httptest.NewRecorder(), grpcRequest())
			if base.served {
				t.Error("a gRPC request reached the HTTP router: it must be intercepted by the OTLP/gRPC dispatcher")
			}
			if protocols == nil {
				t.Fatal("expected a protocol set enabling cleartext HTTP/2, got nil")
			}
			if !protocols.UnencryptedHTTP2() {
				t.Error("cleartext HTTP/2 must be enabled: gRPC rides prior-knowledge h2c on this port")
			}
			if !protocols.HTTP1() {
				t.Error("HTTP/1 must stay enabled: OTLP/HTTP and every other route share this port")
			}
		})
	}
}

// TestHTTPRootReaderModeLeavesProtocolsDefault is the negative half, and the
// reason httpRoot returns both values from one gate. A reader-only node has no
// write path, so it mounts no gRPC handler — and must therefore not advertise
// cleartext HTTP/2 either. Setting Protocols unconditionally would enable h2c
// on readers with nothing behind it, widening the protocols they accept for no
// gain. A nil result leaves net/http's default, which is what readers served
// before the receiver existed.
func TestHTTPRootReaderModeLeavesProtocolsDefault(t *testing.T) {
	base := &nopHandler{}
	root, protocols := httpRoot(base, "reader", writergrpc.Options{})
	if root != http.Handler(base) {
		t.Error("reader-only nodes must serve the router unwrapped, with no gRPC dispatcher")
	}
	if protocols != nil {
		t.Errorf("reader-only nodes must leave Protocols at net/http's default, got %+v", protocols)
	}
}

// captureWarnings collects start-up warnings for the rest of the test.
func captureWarnings(t *testing.T) *[]string {
	t.Helper()
	var warnings []string
	prev := warn
	warn = func(w string) { warnings = append(warnings, w) }
	t.Cleanup(func() { warn = prev })
	return &warnings
}

func TestStartRejectsAnUnknownReadTier(t *testing.T) {
	t.Setenv("GIGAPIPE_METRICS_READ_TIER", "15s")
	cfg := clconfig.New(clconfig.CLOKI_READER, nil, "", "")
	if err := portEnv(cfg); err == nil || !strings.Contains(err.Error(), "GIGAPIPE_METRICS_READ_TIER") {
		t.Errorf("portEnv = %v, want a GIGAPIPE_METRICS_READ_TIER error", err)
	}
}

// configWithDatabases returns a config file's settings holding one database per TTL.
func configWithDatabases(t *testing.T, ttlDays ...int) *clconfig.ClokiConfig {
	t.Helper()
	prev := metricretention.Configured()
	t.Cleanup(func() { metricretention.Configure(prev) })
	cfg := clconfig.New(clconfig.CLOKI_READER, nil, "", "")
	for i, d := range ttlDays {
		cfg.Setting.DATABASE_DATA = append(cfg.Setting.DATABASE_DATA,
			config.ClokiBaseDataBase{Name: fmt.Sprintf("db%d", i), TTLDays: d})
	}
	return cfg
}

func TestStartResolvesTheMetricTiersOfEachDatabaseAndTheForcedTier(t *testing.T) {
	t.Setenv("GIGAPIPE_METRICS_1H_DAYS", "400")
	t.Setenv("METRICS_15S_TTL_DAYS", "9")
	t.Setenv("GIGAPIPE_METRICS_READ_TIER", "5m")
	cfg := configWithDatabases(t, 3, 60)
	if err := portEnv(cfg); err != nil {
		t.Fatal(err)
	}
	s := metricretention.Configured()
	if s.ReadTier != "5m" || s.Rollup(3) != 9 {
		t.Errorf("ReadTier = %q, Rollup = %d, want 5m and 9", s.ReadTier, s.Rollup(3))
	}
	for i, want := range []metricretention.Tiers{
		{RawDays: 3, FiveMinuteDays: 30, HourDays: 400},
		{RawDays: 60, FiveMinuteDays: 60, HourDays: 400},
	} {
		if got := s.Tiers(cfg.Setting.DATABASE_DATA[i].TTLDays, nil); got != want {
			t.Errorf("database %d: tiers = %+v, want %+v", i, got, want)
		}
	}
}

func TestStartConfiguresTheRawTierFromSamplesDaysAndTheGigapipeSettings(t *testing.T) {
	t.Setenv("SAMPLES_DAYS", "12")
	t.Setenv("GIGAPIPE_METRICS_1H_DAYS", "400")
	envalias.Apply()
	cfg := configWithDatabases(t)
	if err := portEnv(cfg); err != nil {
		t.Fatal(err)
	}
	want := metricretention.Tiers{RawDays: 12, FiveMinuteDays: 30, HourDays: 400}
	if got := metricretention.Configured().Tiers(cfg.Setting.DATABASE_DATA[0].TTLDays, nil); got != want {
		t.Errorf("tiers = %+v, want %+v", got, want)
	}
}

func TestStartWarnsAboutTiersThatBreakTheRuleForOneDatabase(t *testing.T) {
	t.Setenv("GIGAPIPE_METRICS_5M_DAYS", "20")
	warnings := captureWarnings(t)
	if err := portEnv(configWithDatabases(t, 7, 30)); err != nil {
		t.Fatal(err)
	}
	if len(*warnings) != 1 || !strings.Contains((*warnings)[0], `database "db1" (ttl_days 30)`) ||
		!strings.Contains((*warnings)[0], "GIGAPIPE_METRICS_5M_DAYS (20)") {
		t.Errorf("warnings = %q, want one GIGAPIPE_METRICS_5M_DAYS warning naming db1 and its ttl_days", *warnings)
	}
}

func TestStartWarnsAboutAnInvalidTierSettingAndKeepsGoing(t *testing.T) {
	t.Setenv("GIGAPIPE_METRICS_1H_DAYS", "off")
	warnings := captureWarnings(t)
	if err := portEnv(configWithDatabases(t, 7)); err != nil {
		t.Fatal(err)
	}
	if len(*warnings) != 1 || !strings.Contains((*warnings)[0], `GIGAPIPE_METRICS_1H_DAYS: invalid value "off"`) {
		t.Errorf("warnings = %q, want one naming GIGAPIPE_METRICS_1H_DAYS and its value", *warnings)
	}
	if got := metricretention.Configured().HourDays; got != 0 {
		t.Errorf("HourDays = %d, want the default", got)
	}
}
