package main

import (
	"flag"
	"fmt"
	"strings"
)

type stringSliceFlag []string

func (s *stringSliceFlag) String() string { return strings.Join(*s, ",") }
func (s *stringSliceFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

// normalizeFlags converts Python commandr --snake_case flags into --kebab-case
// so existing Aurora .aur invocations work unmodified. Stops at "--".
func normalizeFlags(args []string) []string {
	out := make([]string, len(args))
	stop := false
	for i, arg := range args {
		if stop {
			out[i] = arg
			continue
		}
		if arg == "--" {
			stop = true
			out[i] = arg
			continue
		}
		if strings.HasPrefix(arg, "--") && len(arg) > 2 {
			if k, v, hasEq := strings.Cut(arg[2:], "="); hasEq {
				out[i] = "--" + strings.ReplaceAll(k, "_", "-") + "=" + v
			} else {
				out[i] = "--" + strings.ReplaceAll(arg[2:], "_", "-")
			}
		} else {
			out[i] = arg
		}
	}
	return out
}

type runOptions struct {
	managementPort               int
	managementBind               string
	shutdownToken                string
	configSpec                   string
	backend                      string
	validateCommand              string
	readinessURL                 string
	updatePeriod                 int
	maxUpdateFrequency           int
	weightAdjustmentDelaySeconds int
	registrationClass            string
	registrationArgs             stringSliceFlag
	mirrorSource                 string
	mirrorPorts                  string
	mirrorMaxQPS                 int
	mirrorMaxUpdateFrequency     int
	mirrorPIDPath                string
	mirrorTemplatePath           string
	mirrorCommandPath            string
	gorPath                      string
	setup                        bool
	omitZeroMetrics              bool
	enablePprof                  bool
	logLevel                     string

	// Unsupported legacy Python flags guarded for fail-fast safety.
	legacyMetricPublisherClass string
	legacyMetricPublisherArgs  stringSliceFlag
	legacySentryDSN            string
}

func parseRunFlags(args []string) (*runOptions, error) {
	opts := &runOptions{}
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.IntVar(&opts.managementPort, "management-port", 0, "port for the management HTTP server")
	fs.StringVar(&opts.managementBind, "management-bind", "0.0.0.0", "bind address for management HTTP server (e.g. 127.0.0.1)")
	fs.StringVar(&opts.shutdownToken, "shutdown-token", "", "optional Bearer token required for /quitquitquit and /abortabortabort")
	fs.StringVar(&opts.configSpec, "config", "", "JSON string or file:// path to configuration")
	fs.StringVar(&opts.backend, "backend", "nginx", "load balancer backend (nginx)")
	fs.StringVar(&opts.validateCommand, "validate-command", "", "nginx validation command before reload (default \"nginx -t -c {file}\"; \"off\" to disable)")
	fs.StringVar(&opts.readinessURL, "readiness-url", "", "optional HTTP/HTTPS URL verified (2xx) after nginx reload before /health reports OK")
	fs.IntVar(&opts.updatePeriod, "update-period", 2, "seconds between update checks")
	fs.IntVar(&opts.maxUpdateFrequency, "max-update-frequency", 10, "minimum seconds between config updates")
	fs.IntVar(&opts.weightAdjustmentDelaySeconds, "weight-adjustment-delay-seconds", 180, "grace period before applying share adjusters")
	fs.StringVar(&opts.registrationClass, "registration-class", "", "registration plugin class path")
	fs.Var(&opts.registrationArgs, "registration-arg", "key=value registration argument (repeatable)")
	fs.StringVar(&opts.mirrorSource, "mirror-source", "", "JSON source config for gor traffic mirroring")
	fs.StringVar(&opts.mirrorPorts, "mirror-ports", "", "comma-separated local ports to mirror (e.g. \"8080,8081\")")
	fs.IntVar(&opts.mirrorMaxQPS, "mirror-max-qps", 0, "max QPS to mirror to gor repeater (0 = unlimited)")
	fs.IntVar(&opts.mirrorMaxUpdateFrequency, "mirror-max-update-frequency", 15, "seconds between mirror configuration updates")
	fs.StringVar(&opts.mirrorPIDPath, "mirror-pid-path", "/tmp/mirror_pid", "PID file path for managed gor process")
	fs.StringVar(&opts.mirrorTemplatePath, "mirror-template-path", "", "optional Go template path for gor mirror command")
	fs.StringVar(&opts.mirrorCommandPath, "mirror-command-path", "", "output path for generated gor launch script")
	fs.StringVar(&opts.gorPath, "gor-path", "", "path to gor binary (default /opt/go/bin/gor)")
	fs.BoolVar(&opts.setup, "setup", false, "render configuration once and exit")
	fs.BoolVar(&opts.omitZeroMetrics, "omit-zero-metrics", false, "omit zero-valued samples from /metrics (legacy Python mode)")
	fs.BoolVar(&opts.enablePprof, "pprof", false, "expose /debug/pprof/ endpoints on management server")
	fs.StringVar(&opts.logLevel, "log-level", "info", "log level: debug, info, warn, error")

	// Guard legacy flags so non-empty usage fails explicitly instead of silently doing nothing.
	fs.StringVar(&opts.legacyMetricPublisherClass, "metric-publisher-class", "", "(unsupported) legacy metric publisher class")
	fs.Var(&opts.legacyMetricPublisherArgs, "metric-publisher-arg", "(unsupported) legacy metric publisher arg")
	fs.StringVar(&opts.legacySentryDSN, "sentry-dsn", "", "(unsupported) legacy Sentry DSN")

	if err := fs.Parse(normalizeFlags(args)); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if opts.configSpec == "" {
		return nil, fmt.Errorf("--config is required")
	}
	if !opts.setup && (opts.managementPort < 1 || opts.managementPort > 65535) {
		return nil, fmt.Errorf("--management-port (1..65535) is required when not running with --setup")
	}
	if opts.updatePeriod <= 0 {
		return nil, fmt.Errorf("--update-period must be > 0")
	}
	if opts.maxUpdateFrequency < 0 {
		return nil, fmt.Errorf("--max-update-frequency must be >= 0")
	}
	if opts.weightAdjustmentDelaySeconds < 0 {
		return nil, fmt.Errorf("--weight-adjustment-delay-seconds must be >= 0")
	}
	if opts.backend != "nginx" {
		return nil, fmt.Errorf("unsupported --backend %q (only \"nginx\" is supported)", opts.backend)
	}
	if opts.mirrorMaxQPS < 0 {
		return nil, fmt.Errorf("--mirror-max-qps must be >= 0")
	}
	if opts.mirrorMaxUpdateFrequency <= 0 {
		return nil, fmt.Errorf("--mirror-max-update-frequency must be > 0")
	}
	if opts.legacyMetricPublisherClass != "" || len(opts.legacyMetricPublisherArgs) > 0 {
		return nil, fmt.Errorf("--metric-publisher-class/--metric-publisher-arg is not supported in aurproxy-go; use Prometheus /metrics instead")
	}
	if opts.legacySentryDSN != "" {
		return nil, fmt.Errorf("--sentry-dsn is not supported in aurproxy-go")
	}
	return opts, nil
}

type replayOptions struct {
	managementPort           int
	managementBind           string
	shutdownToken            string
	replayPort               string
	replaySource             string
	replayMaxQPS             int
	replayMaxUpdateFrequency int
	replayPIDPath            string
	replayTemplatePath       string
	replayCommandPath        string
	gorPath                  string
	setup                    bool
	omitZeroMetrics          bool
	enablePprof              bool
	logLevel                 string

	legacyMetricPublisherClass string
	legacyMetricPublisherArgs  stringSliceFlag
	legacySentryDSN            string
}

func parseReplayFlags(args []string) (*replayOptions, error) {
	opts := &replayOptions{}
	fs := flag.NewFlagSet("run-replay", flag.ContinueOnError)
	fs.IntVar(&opts.managementPort, "management-port", 0, "port for the management HTTP server")
	fs.StringVar(&opts.managementBind, "management-bind", "0.0.0.0", "bind address for management HTTP server")
	fs.StringVar(&opts.shutdownToken, "shutdown-token", "", "optional Bearer token required for /quitquitquit and /abortabortabort")
	fs.StringVar(&opts.replayPort, "replay-port", "", "port(s) on which the gor replay server listens")
	fs.StringVar(&opts.replaySource, "replay-source", "", "JSON source config to which gor replay server sends traffic")
	fs.IntVar(&opts.replayMaxQPS, "replay-max-qps", 0, "maximum QPS to replay to listeners")
	fs.IntVar(&opts.replayMaxUpdateFrequency, "replay-max-update-frequency", 15, "seconds between replay configuration updates")
	fs.StringVar(&opts.replayPIDPath, "replay-pid-path", "/tmp/mirror_pid", "PID file path for managed gor replay process")
	fs.StringVar(&opts.replayTemplatePath, "replay-template-path", "", "optional Go template path for gor replay command")
	fs.StringVar(&opts.replayCommandPath, "replay-command-path", "", "output path for generated gor replay launch script")
	fs.StringVar(&opts.gorPath, "gor-path", "", "path to gor binary (default /opt/go/bin/gor)")
	fs.BoolVar(&opts.setup, "setup", false, "render replay configuration once and exit")
	fs.BoolVar(&opts.omitZeroMetrics, "omit-zero-metrics", false, "omit zero-valued samples from /metrics")
	fs.BoolVar(&opts.enablePprof, "pprof", false, "expose /debug/pprof/ endpoints on management server")
	fs.StringVar(&opts.logLevel, "log-level", "info", "log level: debug, info, warn, error")

	fs.StringVar(&opts.legacyMetricPublisherClass, "metric-publisher-class", "", "(unsupported) legacy metric publisher class")
	fs.Var(&opts.legacyMetricPublisherArgs, "metric-publisher-arg", "(unsupported) legacy metric publisher arg")
	fs.StringVar(&opts.legacySentryDSN, "sentry-dsn", "", "(unsupported) legacy Sentry DSN")

	if err := fs.Parse(normalizeFlags(args)); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if opts.replaySource == "" {
		return nil, fmt.Errorf("--replay-source is required")
	}
	if opts.replayPort == "" {
		return nil, fmt.Errorf("--replay-port is required")
	}
	if !opts.setup && (opts.managementPort < 1 || opts.managementPort > 65535) {
		return nil, fmt.Errorf("--management-port (1..65535) is required when not running with --setup")
	}
	if opts.replayMaxQPS < 0 {
		return nil, fmt.Errorf("--replay-max-qps must be >= 0")
	}
	if opts.replayMaxUpdateFrequency <= 0 {
		return nil, fmt.Errorf("--replay-max-update-frequency must be > 0")
	}
	if opts.legacyMetricPublisherClass != "" || len(opts.legacyMetricPublisherArgs) > 0 {
		return nil, fmt.Errorf("--metric-publisher-class/--metric-publisher-arg is not supported in aurproxy-go; use Prometheus /metrics instead")
	}
	if opts.legacySentryDSN != "" {
		return nil, fmt.Errorf("--sentry-dsn is not supported in aurproxy-go")
	}
	return opts, nil
}

type syncOptions struct {
	registrationSource string
	registrationClass  string
	registrationArgs   stringSliceFlag
	write              bool
}

func parseSyncFlags(args []string) (*syncOptions, error) {
	opts := &syncOptions{}
	fs := flag.NewFlagSet("synchronize", flag.ContinueOnError)
	fs.StringVar(&opts.registrationSource, "registration-source", "", "JSON source config for synchronize")
	fs.StringVar(&opts.registrationClass, "registration-class", "", "registration plugin class path")
	fs.Var(&opts.registrationArgs, "registration-arg", "key=value registration argument (repeatable)")
	fs.BoolVar(&opts.write, "write", false, "apply changes (default dry-run)")

	if err := fs.Parse(normalizeFlags(args)); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if opts.registrationSource == "" {
		return nil, fmt.Errorf("--registration-source is required")
	}
	if opts.registrationClass == "" {
		return nil, fmt.Errorf("--registration-class is required")
	}
	return opts, nil
}
