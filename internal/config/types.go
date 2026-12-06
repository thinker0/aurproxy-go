package config

import (
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"strconv"
	"strings"
)

const maxConfigFileBytes = 10 << 20 // 10 MiB cap for --config file://

// Port represents a listening port, optionally with TLS enabled ("443:use_ssl").
type Port struct {
	Port   string
	UseSSL bool
}

// String matches Python Port.__str__ (used in ServerSlug computation).
func (p Port) String() string {
	if p.UseSSL {
		return p.Port + ":ssl"
	}
	return p.Port + ":"
}

// ParsePort parses a JSON string or number into a Port.
func ParsePort(raw any) (Port, error) {
	var s string
	switch v := raw.(type) {
	case string:
		s = v
	case float64:
		s = strconv.FormatInt(int64(v), 10)
	case int:
		s = strconv.Itoa(v)
	case int64:
		s = strconv.FormatInt(v, 10)
	case json.Number:
		s = v.String()
	default:
		return Port{}, fmt.Errorf("unsupported port type %T", raw)
	}
	portStr := s
	useSSL := false
	if strings.Contains(s, ":") {
		parts := strings.Split(s, ":")
		portStr = parts[0]
		if len(parts) != 2 || parts[1] != "use_ssl" {
			return Port{}, fmt.Errorf("invalid port modifier in %q (only ':use_ssl' is supported)", s)
		}
		useSSL = true
	}
	portNum, err := strconv.Atoi(portStr)
	if err != nil || portNum < 1 || portNum > 65535 {
		return Port{}, fmt.Errorf("invalid port %q: must be integer 1..65535", s)
	}
	return Port{Port: strconv.Itoa(portNum), UseSSL: useSSL}, nil
}

// UnmarshalJSON accepts JSON numbers (8080) or strings ("8080", "443:use_ssl").
func (p *Port) UnmarshalJSON(data []byte) error {
	var raw any
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.UseNumber()
	if err := dec.Decode(&raw); err != nil {
		return err
	}
	parsed, err := ParsePort(raw)
	if err != nil {
		return err
	}
	*p = parsed
	return nil
}

// SourceEndpoint represents a discovered backend target.
type SourceEndpoint struct {
	Host    string
	Port    int
	Share   *float64 // Optional static share (used by StaticListProxySource)
	Context map[string]any
}

// Key uniquely identifies an endpoint by host:port, matching Python SourceEndpoint.__eq__.
func (e SourceEndpoint) Key() string {
	return fmt.Sprintf("%s:%d", e.Host, e.Port)
}

// SourceLabel returns the "source" label from endpoint context, if present.
func (e SourceEndpoint) SourceLabel() string {
	if e.Context == nil {
		return ""
	}
	if v, ok := e.Context["source"]; ok && v != nil {
		return fmt.Sprint(v)
	}
	return ""
}

// PortForName resolves a named port from Context["port_map"], falling back to e.Port.
func (e SourceEndpoint) PortForName(portName string) int {
	if portName == "" || e.Context == nil {
		return e.Port
	}
	pmRaw, ok := e.Context["port_map"]
	if !ok || pmRaw == nil {
		return e.Port
	}
	switch pm := pmRaw.(type) {
	case map[string]int:
		if p, exists := pm[portName]; exists {
			return p
		}
	case map[string]any:
		if pRaw, exists := pm[portName]; exists {
			if p, err := ToInt(pRaw); err == nil {
				return p
			}
		}
	}
	return e.Port
}

// ShareEndpoint is an endpoint paired with its computed share [0,1] and audit trace.
type ShareEndpoint struct {
	Host    string
	Port    int
	Share   float64
	Audit   AuditItem
	Context map[string]any
}

// ProxyEndpoint is a final backend-facing endpoint with normalized integer weight.
type ProxyEndpoint struct {
	Host    string
	Port    int
	Weight  int
	Audit   AuditItem
	Context map[string]any
}

// ProxyConfig is the root JSON configuration schema for aurproxy.
type ProxyConfig struct {
	Backend           string         `json:"backend"`
	TemplateFile      string         `json:"template_file"`
	ConfigurationFile string         `json:"configuration_file"`
	StatsPort         int            `json:"stats_port"`
	NginxPIDPath      string         `json:"nginx_pid_path"`
	ValidateCommand   string         `json:"validate_command"`
	ReadinessURL      string         `json:"readiness_url"`
	Context           map[string]any `json:"context"`
	Servers           []ServerConfig `json:"servers"`
}

// ServerConfig configures one HTTP or TCP Stream server block.
type ServerConfig struct {
	Hosts            []string       `json:"hosts"`
	Ports            []Port         `json:"ports"`
	HealthcheckRoute string         `json:"healthcheck_route"`
	Routes           []RouteConfig  `json:"routes"`
	Streams          []StreamConfig `json:"streams"`
	Context          map[string]any `json:"context"`
}

// RouteConfig configures an HTTP route mapped to one or more locations.
type RouteConfig struct {
	Locations               []string         `json:"locations"`
	Sources                 []map[string]any `json:"sources"`
	OverflowSources         []map[string]any `json:"overflow_sources"`
	OverflowThresholdPct    *int             `json:"overflow_threshold_pct"`
	EmptyEndpointStatusCode *int             `json:"empty_endpoint_status_code"`
	UseHTTPS                bool             `json:"use_https"`
	RoutePath               string           `json:"route_path"`
	ProxyPassPath           string           `json:"proxy_pass_path"`
	Context                 map[string]any   `json:"context"`
}

// StreamConfig configures a TCP stream block.
type StreamConfig struct {
	Sources              []map[string]any `json:"sources"`
	OverflowSources      []map[string]any `json:"overflow_sources"`
	OverflowThresholdPct *int             `json:"overflow_threshold_pct"`
}

// LoadConfig loads a ProxyConfig from either inline JSON or a "file://<path>" URI.
func LoadConfig(spec string) (*ProxyConfig, error) {
	var raw []byte
	if strings.HasPrefix(spec, "file://") {
		path := strings.TrimPrefix(spec, "file://")
		f, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("failed to read --config file: %w", err)
		}
		defer func() { _ = f.Close() }()
		data, err := io.ReadAll(io.LimitReader(f, maxConfigFileBytes+1))
		if err != nil {
			return nil, fmt.Errorf("failed to read --config file: %w", err)
		}
		if len(data) > maxConfigFileBytes {
			return nil, fmt.Errorf("--config file exceeds maximum size of %d bytes", maxConfigFileBytes)
		}
		raw = data
	} else {
		raw = []byte(spec)
	}

	var cfg ProxyConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("invalid JSON configuration: %w", err)
	}
	if err := ValidateConfig(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// ValidateConfig checks required structural invariants and prevents directive injection.
func ValidateConfig(cfg *ProxyConfig) error {
	if len(cfg.Servers) == 0 {
		return fmt.Errorf("'servers' required")
	}
	if cfg.Backend != "" && cfg.Backend != "nginx" {
		return fmt.Errorf("unsupported backend %q in config (only \"nginx\" is supported)", cfg.Backend)
	}
	if cfg.StatsPort < 0 || cfg.StatsPort > 65535 {
		return fmt.Errorf("invalid stats_port %d: must be 0..65535", cfg.StatsPort)
	}
	if err := ValidateNginxToken("nginx_pid_path", cfg.NginxPIDPath); err != nil {
		return err
	}
	if cfg.ReadinessURL != "" {
		u, err := url.Parse(cfg.ReadinessURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("invalid readiness_url %q: must be an http:// or https:// URL with host", cfg.ReadinessURL)
		}
	}
	if cfg.Context == nil {
		cfg.Context = map[string]any{}
	}
	if err := validateContextMap("context", cfg.Context); err != nil {
		return err
	}
	for i := range cfg.Servers {
		srv := &cfg.Servers[i]
		if len(srv.Ports) == 0 {
			return fmt.Errorf("server[%d]: 'ports' required", i)
		}
		for _, h := range srv.Hosts {
			if err := ValidateNginxToken(fmt.Sprintf("server[%d].hosts", i), h); err != nil {
				return err
			}
		}
		if err := ValidateNginxToken(fmt.Sprintf("server[%d].healthcheck_route", i), srv.HealthcheckRoute); err != nil {
			return err
		}
		if len(srv.Routes) == 0 && len(srv.Streams) == 0 {
			return fmt.Errorf("server[%d]: at least one ProxyStream or ProxyRoute required", i)
		}
		if len(srv.Routes) > 0 && len(srv.Streams) > 0 {
			return fmt.Errorf("server[%d]: HTTP and TCP balancing not supported at the same time", i)
		}
		if srv.Context == nil {
			srv.Context = map[string]any{}
		}
		if err := validateContextMap(fmt.Sprintf("server[%d].context", i), srv.Context); err != nil {
			return err
		}
		for j := range srv.Routes {
			r := &srv.Routes[j]
			if len(r.Locations) == 0 {
				return fmt.Errorf("server[%d].routes[%d]: 'locations' required", i, j)
			}
			for _, loc := range r.Locations {
				if err := ValidateNginxToken(fmt.Sprintf("server[%d].routes[%d].locations", i, j), loc); err != nil {
					return err
				}
			}
			if err := ValidateNginxToken(fmt.Sprintf("server[%d].routes[%d].route_path", i, j), r.RoutePath); err != nil {
				return err
			}
			if err := ValidateNginxToken(fmt.Sprintf("server[%d].routes[%d].proxy_pass_path", i, j), r.ProxyPassPath); err != nil {
				return err
			}
			if r.OverflowThresholdPct != nil && (*r.OverflowThresholdPct < 0 || *r.OverflowThresholdPct > 100) {
				return fmt.Errorf("server[%d].routes[%d]: overflow_threshold_pct must be 0..100", i, j)
			}
			if r.EmptyEndpointStatusCode != nil && (*r.EmptyEndpointStatusCode < 100 || *r.EmptyEndpointStatusCode > 599) {
				return fmt.Errorf("server[%d].routes[%d]: empty_endpoint_status_code must be 100..599", i, j)
			}
			if len(r.Sources) == 0 {
				return fmt.Errorf("server[%d].routes[%d]: 'sources' required", i, j)
			}
			if r.Context == nil {
				r.Context = map[string]any{}
			}
			if err := validateContextMap(fmt.Sprintf("server[%d].routes[%d].context", i, j), r.Context); err != nil {
				return err
			}
		}
		for j := range srv.Streams {
			st := &srv.Streams[j]
			if st.OverflowThresholdPct != nil && (*st.OverflowThresholdPct < 0 || *st.OverflowThresholdPct > 100) {
				return fmt.Errorf("server[%d].streams[%d]: overflow_threshold_pct must be 0..100", i, j)
			}
			if len(st.Sources) == 0 {
				return fmt.Errorf("server[%d].streams[%d]: 'sources' required", i, j)
			}
		}
	}
	return nil
}

// ToInt converts JSON-decoded numeric or string values to int.
func ToInt(v any) (int, error) {
	switch x := v.(type) {
	case int:
		return x, nil
	case int64:
		return int(x), nil
	case float64:
		return int(x), nil
	case json.Number:
		i, err := x.Int64()
		if err != nil {
			f, ferr := x.Float64()
			if ferr != nil {
				return 0, err
			}
			return int(f), nil
		}
		return int(i), nil
	case string:
		return strconv.Atoi(strings.TrimSpace(x))
	default:
		return 0, fmt.Errorf("cannot convert %T to int", v)
	}
}

// ToFloat64 converts JSON-decoded numeric or string values to float64.
func ToFloat64(v any) (float64, error) {
	switch x := v.(type) {
	case float64:
		return x, nil
	case int:
		return float64(x), nil
	case int64:
		return float64(x), nil
	case json.Number:
		return x.Float64()
	case string:
		return strconv.ParseFloat(strings.TrimSpace(x), 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to float64", v)
	}
}

// ToString extracts a string value if non-nil.
func ToString(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

// IsTruish matches Python BaseRegisterer.is_truish and flexible JSON boolean values.
func IsTruish(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return x == "true" || x == "True" || x == "1"
	case float64:
		return x != 0
	case int:
		return x != 0
	default:
		return false
	}
}
