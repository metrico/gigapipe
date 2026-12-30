package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/grafana/pyroscope-go"
	clconfig "github.com/metrico/cloki-config"
	"github.com/metrico/cloki-config/config"
	"github.com/metrico/qryn/v5/ctrl"
	ctrlmaintenance "github.com/metrico/qryn/v5/ctrl/maintenance"
	"github.com/metrico/qryn/v5/nestedset"
	"github.com/metrico/qryn/v5/reader"
	"github.com/metrico/qryn/v5/reader/promql/metricread"
	"github.com/metrico/qryn/v5/reader/traceql/traceqlconfig"
	"github.com/metrico/qryn/v5/reader/utils/logger"
	"github.com/metrico/qryn/v5/reader/utils/middleware"
	"github.com/metrico/qryn/v5/reader/utils/tables"
	rulerrouter "github.com/metrico/qryn/v5/ruler/router"
	"github.com/metrico/qryn/v5/shared/commonroutes"
	"github.com/metrico/qryn/v5/shared/distconfig"
	"github.com/metrico/qryn/v5/shared/envalias"
	"github.com/metrico/qryn/v5/shared/metricretention"
	"github.com/metrico/qryn/v5/view"
	"github.com/metrico/qryn/v5/writer"
	writergrpc "github.com/metrico/qryn/v5/writer/grpc"
)

var appFlags CommandLineFlags

// params for Flags
type CommandLineFlags struct {
	InitializeDB    *bool   `json:"initialize_db"`
	ShowHelpMessage *bool   `json:"help"`
	ShowVersion     *bool   `json:"version"`
	ConfigPath      *string `json:"config_path"`
}

/* init flags */
func initFlags() {
	appFlags.InitializeDB = flag.Bool("initialize_db", false, "initialize the database and create all tables")
	appFlags.ShowHelpMessage = flag.Bool("help", false, "show help")
	appFlags.ShowVersion = flag.Bool("version", false, "show version")
	appFlags.ConfigPath = flag.String("config", "", "the path to the config file")
	flag.Parse()
}

func boolEnv(key string) (bool, error) {
	val := os.Getenv(key)
	if slices.Contains([]string{"true", "1", "yes", "y"}, val) {
		return true, nil
	}
	if slices.Contains([]string{"false", "0", "no", "n", ""}, val) {
		return false, nil
	}
	return false, fmt.Errorf("%s value must be one of [no, n, false, 0, yes, y, true, 1]", key)
}

func initDB(cfg *clconfig.ClokiConfig) {
	bVal, err := boolEnv("OMIT_CREATE_TABLES")
	if err != nil {
		panic(err)
	}
	if bVal {
		return
	}
	err = ctrl.Init(cfg, "gigapipe")
	if err != nil {
		panic(err)
	}
	err = ctrl.Rotate(cfg, "gigapipe")
	if err != nil {
		panic(err)
	}
}

func portCHEnv(cfg *clconfig.ClokiConfig) error {
	if len(cfg.Setting.DATABASE_DATA) > 0 {
		return nil
	}
	cfg.Setting.DATABASE_DATA = []config.ClokiBaseDataBase{{
		ReadTimeout:  30,
		WriteTimeout: 30,
	}}
	db := "cloki"
	if os.Getenv("CLICKHOUSE_DB") != "" {
		db = os.Getenv("CLICKHOUSE_DB")
	}
	cfg.Setting.DATABASE_DATA[0].Name = db
	if os.Getenv("CLUSTER_NAME") != "" {
		cfg.Setting.DATABASE_DATA[0].ClusterName = os.Getenv("CLUSTER_NAME")
		cfg.Setting.DATABASE_DATA[0].Cloud = true
	}
	server := "localhost"
	if os.Getenv("CLICKHOUSE_SERVER") != "" {
		server = os.Getenv("CLICKHOUSE_SERVER")
	}
	cfg.Setting.DATABASE_DATA[0].Host = server
	// TODO: add to readme to change port to tcp (9000) instead of http
	strPort := "9000"
	if os.Getenv("CLICKHOUSE_PORT") != "" {
		strPort = os.Getenv("CLICKHOUSE_PORT")
	}
	port, err := strconv.ParseUint(strPort, 10, 32)
	if err != nil {
		return fmt.Errorf("invalid port number: %w", err)
	}
	cfg.Setting.DATABASE_DATA[0].Port = uint32(port)
	if os.Getenv("CLICKHOUSE_AUTH") != "" {
		auth := strings.SplitN(os.Getenv("CLICKHOUSE_AUTH"), ":", 2)
		cfg.Setting.DATABASE_DATA[0].User = auth[0]
		if len(auth) > 1 {
			cfg.Setting.DATABASE_DATA[0].Password = auth[1]
		}
	}
	if os.Getenv("ADVANCED_SAMPLES_ORDERING") != "" {
		cfg.Setting.DATABASE_DATA[0].SamplesOrdering = os.Getenv("ADVANCED_SAMPLES_ORDERING")
	}
	// TODO: add to readme
	switch os.Getenv("CLICKHOUSE_PROTO") {
	case "http", "https":
		httpPort := uint32(8123)
		if os.Getenv("CLICKHOUSE_PORT") != "" {
			httpPort = cfg.Setting.DATABASE_DATA[0].Port
		}
		cfg.Setting.DATABASE_DATA[0].HttpPort = httpPort
		cfg.Setting.DATABASE_DATA[0].Port = 0
	}
	cfg.Setting.DATABASE_DATA[0].Secure = os.Getenv("CLICKHOUSE_PROTO") == "https" ||
		os.Getenv("CLICKHOUSE_PROTO") == "tls"
	if os.Getenv("SELF_SIGNED_CERT") != "" {
		insecureSkipVerify, err := boolEnv("SELF_SIGNED_CERT")
		if err != nil {
			return fmt.Errorf("invalid self_signed_cert value: %w", err)
		}
		cfg.Setting.DATABASE_DATA[0].InsecureSkipVerify = insecureSkipVerify
	}

	cfg.Setting.DATABASE_DATA[0].TTLDays = 7
	if os.Getenv("SAMPLES_DAYS") != "" {
		days, err := strconv.Atoi(os.Getenv("SAMPLES_DAYS"))
		if err != nil {
			return fmt.Errorf("invalid samples_days value: %w", err)
		}
		cfg.Setting.DATABASE_DATA[0].TTLDays = days
	}
	cfg.Setting.DATABASE_DATA[0].MetricsRawDays = metricretention.EnvDays(os.Getenv, "GIGAPIPE_METRICS_RAW_DAYS", warn)
	cfg.Setting.DATABASE_DATA[0].MetricsHourDays = metricretention.EnvDays(os.Getenv, "GIGAPIPE_METRICS_1H_DAYS", warn)

	if os.Getenv("STORAGE_POLICY") != "" {
		cfg.Setting.DATABASE_DATA[0].StoragePolicy = os.Getenv("STORAGE_POLICY")
	}

	cfg.Setting.ClokiReader.OmitEmptyValues, err = boolEnv("ADVANCED_OMIT_EMPTY_VALUES")
	if err != nil {
		return fmt.Errorf("invalid ADVANCED_OMIT_EMPTY_VALUES value: %w", err)
	}

	return nil
}

func portEnv(cfg *clconfig.ClokiConfig) error {
	err := portCHEnv(cfg)
	if err != nil {
		return err
	}
	if os.Getenv("QRYN_LOGIN") != "" {
		cfg.Setting.AUTH_SETTINGS.BASIC.Username = os.Getenv("QRYN_LOGIN")
	}
	if os.Getenv("CLOKI_LOGIN") != "" {
		cfg.Setting.AUTH_SETTINGS.BASIC.Username = os.Getenv("CLOKI_LOGIN")
	}
	if os.Getenv("QRYN_PASSWORD") != "" {
		cfg.Setting.AUTH_SETTINGS.BASIC.Password = os.Getenv("QRYN_PASSWORD")
	}
	if os.Getenv("CLOKI_PASSWORD") != "" {
		cfg.Setting.AUTH_SETTINGS.BASIC.Password = os.Getenv("CLOKI_PASSWORD")
	}
	if os.Getenv("CORS_ALLOW_ORIGIN") != "" {
		cfg.Setting.HTTP_SETTINGS.Cors.Enable = true
		cfg.Setting.HTTP_SETTINGS.Cors.Origin = os.Getenv("CORS_ALLOW_ORIGIN")
	}
	if os.Getenv("PORT") != "" {
		port, err := strconv.Atoi(os.Getenv("PORT"))
		if err != nil {
			return fmt.Errorf("invalid port number: %w", err)
		}
		cfg.Setting.HTTP_SETTINGS.Port = port
	}
	if os.Getenv("HOST") != "" {
		cfg.Setting.HTTP_SETTINGS.Host = os.Getenv("HOST")
	}
	if cfg.Setting.HTTP_SETTINGS.Host == "" {
		cfg.Setting.HTTP_SETTINGS.Host = "0.0.0.0"
	}
	if os.Getenv("ADVANCED_PROMETHEUS_MAX_SAMPLES") != "" {
		maxSamples, err := strconv.Atoi(os.Getenv("ADVANCED_PROMETHEUS_MAX_SAMPLES"))
		if err != nil {
			return fmt.Errorf("invalid max samples value `%d`: %w", maxSamples, err)
		}
		cfg.Setting.SYSTEM_SETTINGS.MetricsMaxSamples = maxSamples
	}
	mode := "all"
	if os.Getenv("MODE") != "" {
		mode = os.Getenv("MODE")
	}
	readonly, err := boolEnv("READONLY")
	if err != nil {
		return err
	}
	if readonly && mode == "all" {
		mode = "reader"
	}

	cfg.Setting.SYSTEM_SETTINGS.Mode = mode

	if os.Getenv("BULK_MAX_SIZE_BYTES") != "" {
		maxSize, err := strconv.ParseInt(os.Getenv("BULK_MAX_SIZE_BYTES"), 10, 63)
		if err != nil {
			return fmt.Errorf("invalid max size value `%d`: %w", maxSize, err)
		}
		cfg.Setting.SYSTEM_SETTINGS.DBBulk = maxSize
	}

	strMaxAge := "100"
	if os.Getenv("BULK_MAX_AGE_MS") != "" {
		strMaxAge = os.Getenv("BULK_MAX_AGE_MS")
	}
	maxAge, err := strconv.Atoi(strMaxAge)
	if err != nil {
		return fmt.Errorf("invalid max age value `%d`: %w", maxAge, err)
	}
	cfg.Setting.SYSTEM_SETTINGS.DBTimer = float64(maxAge) / 1000

	// Enable pattern the logs drilldown feature (pattern detection, etc.). Default is "false"
	if os.Getenv("LOG_DRILLDOWN") != "" {
		cfg.Setting.DRILLDOWN_SETTINGS.LogDrilldown, err = boolEnv("LOG_DRILLDOWN")
		if err != nil {
			return err
		}
	}

	// How similar log strings should be to form a pattern (0-1) where:
	//   0 - completely different
	//   1 - same string
	// Default is 0.7
	if os.Getenv("LOG_PATTERN_SIMILARITY") != "" {
		cfg.Setting.DRILLDOWN_SETTINGS.LogPatternsSimilarity, err = strconv.ParseFloat(
			os.Getenv("LOG_PATTERN_SIMILARITY"), 64)
		if err != nil {
			return err
		}
	}

	// How many log patterns should be read upon a read request (default is 300)
	if os.Getenv("LOG_PATTERN_READ_LIMIT") != "" {
		cfg.Setting.DRILLDOWN_SETTINGS.LogPatternsReadLimit, err = strconv.Atoi(
			os.Getenv("LOG_PATTERN_READ_LIMIT"))
		if err != nil {
			return err
		}
	}

	portPatternEnv(cfg)

	if os.Getenv("LOG_LEVEL") != "" {
		cfg.Setting.LOG_SETTINGS.Level = os.Getenv("LOG_LEVEL")
	}

	// Maintenance reads METRICS_15S_TTL_DAYS itself; start-up only reports an invalid value.
	metricretention.EnvDays(os.Getenv, "METRICS_15S_TTL_DAYS", warn)
	for _, db := range cfg.Setting.DATABASE_DATA {
		metricretention.Resolve(db.MetricsRawDays, db.MetricsHourDays, func(w string) {
			warn(fmt.Sprintf("database %q: %s", db.Name, w))
		})
	}
	if v := os.Getenv("GIGAPIPE_METRICS_READ_TIER"); v != "" {
		if _, ok := metricread.TierNamed(v); !ok {
			return fmt.Errorf("GIGAPIPE_METRICS_READ_TIER: invalid value %q, want raw or 1h", v)
		}
	}
	return nil
}

// portPatternEnv applies the pattern extraction limits set in the environment.
// An invalid value is reported through warn and leaves the configured value.
func portPatternEnv(cfg *clconfig.ClokiConfig) {
	// Longest log line in KB that takes part in pattern extraction, 0 for no limit.
	if n, ok := intEnv("GIGAPIPE_LOG_PATTERN_MAX_LINE_KB", 0); ok {
		cfg.Setting.DRILLDOWN_SETTINGS.LogPatternsMaxLineKB = n
	}
	// Log text in MB that may wait for pattern extraction.
	if n, ok := intEnv("GIGAPIPE_LOG_PATTERN_QUEUE_MB", 1); ok {
		cfg.Setting.DRILLDOWN_SETTINGS.LogPatternsQueueMB = n
	}
}

// intEnv reads the environment variable name as a whole number of at least
// minimum. ok is false when it is unset, or invalid, which is reported through
// warn.
func intEnv(name string, minimum int) (n int, ok bool) {
	v := os.Getenv(name)
	if v == "" {
		return 0, false
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < minimum {
		warn(fmt.Sprintf("%s: invalid value %q, want a whole number of at least %d; ignoring it", name, v, minimum))
		return 0, false
	}
	return n, true
}

// warn reports a start-up configuration problem that does not stop start-up.
var warn = func(w string) { fmt.Fprintln(os.Stderr, "warning:", w) }

func main() {
	// Before anything reads configuration: make the GIGAPIPE_ variables new
	// deployments should use feed the legacy names cloki-config and the call
	// sites below still read. See shared/envalias.
	for _, w := range envalias.Apply() {
		fmt.Fprintln(os.Stderr, "warning:", w)
	}
	initFlags()
	initPyro()
	start()
}

func start() {
	distconfig.Init()
	if err := traceqlconfig.Init(); err != nil {
		panic(err)
	}
	tables.InitDistTableNames()
	var configPaths []string
	if _, err := os.Stat(*appFlags.ConfigPath); err == nil {
		configPaths = append(configPaths, *appFlags.ConfigPath)
	}
	cfg := clconfig.New(clconfig.CLOKI_READER, configPaths, "", "")

	cfg.ReadConfig()

	err := portEnv(cfg)
	if err != nil {
		panic(err)
	}
	if cfg.Setting.HTTP_SETTINGS.Port == 0 {
		cfg.Setting.HTTP_SETTINGS.Port = 3100
	}

	if cfg.Setting.SYSTEM_SETTINGS.Mode == "all" || cfg.Setting.SYSTEM_SETTINGS.Mode == "writer" ||
		cfg.Setting.SYSTEM_SETTINGS.Mode == "init_only" {
		initDB(cfg)
	}
	if os.Getenv("MODE") == "init_only" {
		return
	}
	startNestedSetNumberer(cfg)

	app := http.NewServeMux()
	commonroutes.RegisterCommonRoutes(app)
	cfg.Setting.LOG_SETTINGS.Stdout = true
	for _, step := range bootSequence(cfg.Setting.SYSTEM_SETTINGS.Mode) {
		step.run(cfg, app)
	}

	httpURL := fmt.Sprintf("%s:%d", cfg.Setting.HTTP_SETTINGS.Host, cfg.Setting.HTTP_SETTINGS.Port)
	grpcOpts := writergrpc.Options{
		BasicAuthUser: cfg.Setting.AUTH_SETTINGS.BASIC.Username,
		BasicAuthPass: cfg.Setting.AUTH_SETTINGS.BASIC.Password,
	}
	httpStart(middleware.WrapServer(cfg, app), httpURL, cfg.Setting.SYSTEM_SETTINGS.Mode, grpcOpts)

}

// bootStep is one subsystem initializer in the HTTP boot sequence.
type bootStep struct {
	name string
	run  func(cfg *clconfig.ClokiConfig, app *http.ServeMux)
}

// bootSequence returns the subsystem initializers to run, in order, for a mode.
// The ordering is split out of start() so it can be asserted directly, because
// the order is a correctness constraint and has silently regressed before:
//
//   - writer before ruler: the ruler's in-process write-back uses the writer's
//     ClickHouse client, set by writer.Init.
//   - reader before ruler: the ruler evaluates rules through the reader registry
//     that reader.Init populates; a ruler built before it captures a nil session
//     and fails only later, when a rule is evaluated.
func bootSequence(mode string) []bootStep {
	in := func(modes ...string) bool { return slices.Contains(modes, mode) }
	var steps []bootStep
	if in("all", "writer", "") {
		steps = append(steps, bootStep{"writer", func(cfg *clconfig.ClokiConfig, app *http.ServeMux) { writer.Init(cfg, app) }})
	}
	if in("all", "reader", "") {
		steps = append(steps, bootStep{"reader", func(cfg *clconfig.ClokiConfig, app *http.ServeMux) { reader.Init(cfg, app) }})
	}
	if in("all", "") {
		steps = append(steps, bootStep{"ruler", func(cfg *clconfig.ClokiConfig, app *http.ServeMux) { rulerrouter.Init(cfg, app) }})
	}
	if in("all", "reader", "") {
		steps = append(steps, bootStep{"view", func(cfg *clconfig.ClokiConfig, app *http.ServeMux) { view.Init(cfg, app) }})
	}
	return steps
}

var listener net.Listener

var numberer *nestedset.Numberer

// startNestedSetNumberer enters an instance that boots the writer into the
// nested-set numberer's election, unless its settings turn it off there.
// Invalid settings there fail startup; a server it can't run on only logs an
// error.
func startNestedSetNumberer(cfg *clconfig.ClokiConfig) {
	if !bootsWriter(cfg.Setting.SYSTEM_SETTINGS.Mode) {
		return
	}
	nsCfg, err := nestedset.ConfigFromEnv()
	if err != nil {
		panic(err)
	}
	if !nsCfg.Enabled {
		logger.Info("nested-set numberer off on this instance: " + nestedset.EnabledEnv + " is false")
		return
	}
	if len(cfg.Setting.DATABASE_DATA) == 0 {
		return
	}
	db := cfg.Setting.DATABASE_DATA[0]
	conn, err := ctrlmaintenance.ConnectV2(&db, true)
	if err != nil {
		logger.Error("nested-set numberer not started: ", err.Error())
		return
	}
	var store nestedset.Store = nestedset.ConnStore{Conn: conn}
	if db.ClusterName != "" {
		store = nestedset.ClusterStore{Conn: conn, Cluster: db.ClusterName, Database: db.Name}
	}
	numberer = nestedset.Start(context.Background(), store, nsCfg, logger.Logger)
}

func stop() {
	listener.Close()
}

// shutdownTimeout is the maximum time we wait for in-flight requests and
// background flushes to complete before forcibly exiting.
const shutdownTimeout = 30 * time.Second

// servesGRPC reports whether a node in this mode mounts the OTLP/gRPC
// receiver, which ingests through the writer.
func servesGRPC(mode string) bool {
	return bootsWriter(mode)
}

// bootsWriter reports whether a node in this mode boots the writer.
func bootsWriter(mode string) bool {
	return slices.ContainsFunc(bootSequence(mode), func(s bootStep) bool { return s.name == "writer" })
}

// httpRoot returns the root handler and protocol set for the shared HTTP
// server. It is split out of httpStart so the mode gating can be asserted
// directly: httpStart binds a listener and blocks on signals, so the decision
// is untestable while it stays inline.
//
// Both return values come from one gate, deliberately: cleartext
// (prior-knowledge) HTTP/2 exists here only to carry gRPC, so a node that
// mounts no gRPC dispatcher must not advertise it either. A nil
// *http.Protocols leaves net/http's default of HTTP/1 plus HTTP/2 over TLS.
func httpRoot(server http.Handler, mode string, grpcOpts writergrpc.Options) (http.Handler, *http.Protocols) {
	if !servesGRPC(mode) {
		return server, nil
	}
	return writergrpc.Mux(server, grpcOpts), writergrpc.Protocols()
}

func httpStart(server http.Handler, httpURL string, mode string, grpcOpts writergrpc.Options) {
	logger.Info("Starting service")
	var err error
	listener, err = net.Listen("tcp", httpURL)
	if err != nil {
		logger.Error("Error creating listener:", err)
		panic(err)
	}

	root, protocols := httpRoot(server, mode, grpcOpts)
	httpServer := &http.Server{Handler: root, Protocols: protocols}

	// Start serving in a goroutine so we can block on the signal below.
	go func() {
		if err := httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("Error serving:", err)
			panic(err)
		}
	}()

	logger.Info("Server is listening on", httpURL)

	// Block until SIGTERM or SIGINT.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	received := <-sig
	logger.Info(fmt.Sprintf("Received signal %v, starting graceful shutdown...", received))

	// 1. Stop accepting new connections and drain in-flight HTTP requests.
	// gRPC is served through this same http.Server (see writergrpc.Mux), and
	// grpc.Server.GracefulStop has no effect on RPCs served via ServeHTTP, so
	// this Shutdown call is what drains in-flight gRPC requests too.
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := httpServer.Shutdown(ctx); err != nil {
		logger.Error("HTTP server shutdown error:", err)
	}

	if numberer != nil {
		numberer.Stop()
	}

	// 2. Stop the ruler (cancels evaluation loops, waits for in-flight evals).
	if mode == "all" || mode == "" {
		rulerrouter.Stop()
	}

	// 3. Stop the writer (flushes batches to ClickHouse, closes connections).
	if mode == "all" || mode == "writer" || mode == "" {
		writer.Stop()
	}

	// 4. Stop the reader (watchdog + registry).
	if mode == "all" || mode == "reader" || mode == "" {
		reader.Stop()
	}

	logger.Info("Graceful shutdown complete")
}

func initPyro() {
	// Pyroscope configuration
	serverAddress := os.Getenv("PYROSCOPE_SERVER_ADDRESS")
	if serverAddress == "" {
		return
	}

	applicationName := os.Getenv("PYROSCOPE_APPLICATION_NAME")
	if applicationName == "" {
		applicationName = "gigapipe"
	}

	// Initialize Pyroscope
	config := pyroscope.Config{
		ApplicationName: applicationName,
		ServerAddress:   serverAddress,
		Logger:          pyroscope.StandardLogger,

		ProfileTypes: []pyroscope.ProfileType{
			pyroscope.ProfileCPU,
			pyroscope.ProfileAllocObjects,
			pyroscope.ProfileAllocSpace,
			pyroscope.ProfileInuseObjects,
			pyroscope.ProfileInuseSpace,
			pyroscope.ProfileGoroutines,
		},
	}

	_, err := pyroscope.Start(config)
	if err != nil {
		log.Fatalf("Failed to start Pyroscope: %v", err)
	}
	fmt.Println("Pyroscope profiling started")
}
