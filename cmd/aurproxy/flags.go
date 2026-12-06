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
	updatePeriod                 int
	maxUpdateFrequency           int
	weightAdjustmentDelaySeconds int
	registrationClass            string
	registrationArgs             stringSliceFlag
	setup                        bool
	omitZeroMetrics              bool
	enablePprof                  bool
	logLevel                     string

	// Unsupported legacy Python flags guarded for fail-fast safety.
	legacyMetricPublisherClass string
	legacyMetricPublisherArgs  stringSliceFlag
	legacyMirrorSource         string
	legacyMirrorPorts          string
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
	fs.StringVar(&opts.validateCommand, "validate-command", "", "optional nginx validation command (e.g. \"nginx -t -c {file}\")")
	fs.IntVar(&opts.updatePeriod, "update-period", 2, "seconds between update checks")
	fs.IntVar(&opts.maxUpdateFrequency, "max-update-frequency", 10, "minimum seconds between config updates")
	fs.IntVar(&opts.weightAdjustmentDelaySeconds, "weight-adjustment-delay-seconds", 180, "grace period before applying share adjusters")
	fs.StringVar(&opts.registrationClass, "registration-class", "", "registration plugin class path")
	fs.Var(&opts.registrationArgs, "registration-arg", "key=value registration argument (repeatable)")
	fs.BoolVar(&opts.setup, "setup", false, "render configuration once and exit")
	fs.BoolVar(&opts.omitZeroMetrics, "omit-zero-metrics", false, "omit zero-valued samples from /metrics (legacy Python mode)")
	fs.BoolVar(&opts.enablePprof, "pprof", false, "expose /debug/pprof/ endpoints on management server")
	fs.StringVar(&opts.logLevel, "log-level", "info", "log level: debug, info, warn, error")

	// Guard legacy flags so non-empty usage fails explicitly instead of silently doing nothing.
	fs.StringVar(&opts.legacyMetricPublisherClass, "metric-publisher-class", "", "(unsupported) legacy metric publisher class")
	fs.Var(&opts.legacyMetricPublisherArgs, "metric-publisher-arg", "(unsupported) legacy metric publisher arg")
	fs.StringVar(&opts.legacyMirrorSource, "mirror-source", "", "(unsupported) legacy gor mirror source")
	fs.StringVar(&opts.legacyMirrorPorts, "mirror-ports", "", "(unsupported) legacy gor mirror ports")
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
	if opts.legacyMetricPublisherClass != "" || len(opts.legacyMetricPublisherArgs) > 0 {
		return nil, fmt.Errorf("--metric-publisher-class/--metric-publisher-arg is not supported in aurproxy-go; use Prometheus /metrics instead")
	}
	if opts.legacyMirrorSource != "" || opts.legacyMirrorPorts != "" {
		return nil, fmt.Errorf("--mirror-source/--mirror-ports is not supported in aurproxy-go")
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
