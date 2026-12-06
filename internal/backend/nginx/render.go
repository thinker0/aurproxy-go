package nginx

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"fmt"
	"os"
	"strings"
	"sync"
	"text/template"

	gonjaexec "github.com/nikolalohinski/gonja/v2/exec"
	"github.com/thinker0/aurproxy-go/internal/config"
)

//go:embed templates/nginx.conf.tmpl
var defaultTemplateContent string

const (
	DefaultTemplatePath    = "./templates/nginx/nginx.conf.template"
	AltDefaultTemplatePath = "templates/nginx/nginx.conf.template"
)

// TemplateData is the root context passed to nginx.conf.tmpl.
type TemplateData struct {
	Context       map[string]any
	StatsPort     int
	NginxPIDPath  string
	HTTPServers   []ServerView
	StreamServers []ServerView
}

// ServerView represents a rendered HTTP or TCP stream server block.
type ServerView struct {
	Slug             string
	Hosts            []string
	Ports            []config.Port
	UseSSL           bool
	HealthcheckRoute string
	Context          map[string]any
	Routes           []RouteView
	Streams          []StreamView
}

// RouteView represents one HTTP route with resolved endpoints.
type RouteView struct {
	Slug                    string
	Locations               []string
	Protocol                string
	RoutePath               string
	EmptyEndpointStatusCode int
	Context                 map[string]any
	Endpoints               []config.ProxyEndpoint
}

// StreamView represents one TCP stream with resolved endpoints.
type StreamView struct {
	Slug      string
	Endpoints []config.ProxyEndpoint
}

type cachedTemplate struct {
	goTmpl    *template.Template
	jinjaTmpl *gonjaexec.Template
	hash      [sha256.Size]byte
}

// Renderer compiles, caches, and executes Go text/template Nginx templates.
// External template files are keyed by content hash so in-place edits are picked up immediately.
type Renderer struct {
	embedded *template.Template
	mu       sync.RWMutex
	cache    map[string]cachedTemplate
}

// NewRenderer creates a new Renderer preloaded with the embedded default template.
func NewRenderer() (*Renderer, error) {
	tmpl, err := parseTemplate("default", defaultTemplateContent)
	if err != nil {
		return nil, fmt.Errorf("failed to parse embedded nginx template: %w", err)
	}
	return &Renderer{
		embedded: tmpl,
		cache:    make(map[string]cachedTemplate),
	}, nil
}

// ValidateTemplate eagerly loads and parses templatePath at startup (fail-fast before LB registration).
func (r *Renderer) ValidateTemplate(templatePath string) error {
	_, err := r.getTemplate(templatePath)
	return err
}

// Render renders templatePath (using embedded template for "" or legacy DefaultTemplatePath).
// Supports both Go text/template and Jinja2 (via gonja/v2) external template files.
func (r *Renderer) Render(templatePath string, data TemplateData) (string, error) {
	entry, err := r.getTemplate(templatePath)
	if err != nil {
		return "", err
	}
	if entry.jinjaTmpl != nil {
		return executeJinjaTemplate(entry.jinjaTmpl, data)
	}
	var buf bytes.Buffer
	if err := entry.goTmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("failed to execute nginx template: %w", err)
	}
	return buf.String(), nil
}

func (r *Renderer) getTemplate(templatePath string) (cachedTemplate, error) {
	switch templatePath {
	case "", DefaultTemplatePath, AltDefaultTemplatePath:
		return cachedTemplate{goTmpl: r.embedded}, nil
	}

	raw, err := os.ReadFile(templatePath)
	if err != nil {
		return cachedTemplate{}, fmt.Errorf("failed to read template %q: %w", templatePath, err)
	}
	sum := sha256.Sum256(raw)

	r.mu.RLock()
	entry, ok := r.cache[templatePath]
	r.mu.RUnlock()
	if ok && entry.hash == sum {
		return entry, nil
	}

	body := string(raw)
	var compiled cachedTemplate
	compiled.hash = sum

	if !looksLikeGoTemplate(body) && looksLikeJinjaTemplate(body) {
		jt, jErr := parseJinjaTemplate(body)
		if jErr != nil {
			return cachedTemplate{}, fmt.Errorf("failed to parse Jinja2 template %q: %w", templatePath, jErr)
		}
		compiled.jinjaTmpl = jt
	} else {
		gt, gErr := parseTemplate(templatePath, body)
		if gErr == nil {
			compiled.goTmpl = gt
		} else {
			jt, jErr := parseJinjaTemplate(body)
			if jErr != nil {
				return cachedTemplate{}, fmt.Errorf("failed to parse template %q (Go template error: %v; Jinja2 error: %v)", templatePath, gErr, jErr)
			}
			compiled.jinjaTmpl = jt
		}
	}

	r.mu.Lock()
	r.cache[templatePath] = compiled
	r.mu.Unlock()
	return compiled, nil
}

func parseTemplate(name, body string) (*template.Template, error) {
	return template.New(name).Funcs(templateFuncs()).Option("missingkey=zero").Parse(body)
}

func templateFuncs() template.FuncMap {
	return template.FuncMap{
		"default": func(val, fallback any) any {
			if isEmptyValue(val) {
				return fallback
			}
			// Render whole floats (from JSON decoding) without trailing ".0".
			if f, ok := val.(float64); ok && f == float64(int64(f)) {
				return int64(f)
			}
			return val
		},
		"isTruish": func(val any) bool {
			return config.IsTruish(val)
		},
		"hasActiveEndpoints": func(eps []config.ProxyEndpoint) bool {
			for _, ep := range eps {
				if ep.Weight > 0 {
					return true
				}
			}
			return false
		},
		"hasActiveStreamEndpoints": func(streams []StreamView) bool {
			for _, st := range streams {
				for _, ep := range st.Endpoints {
					if ep.Weight > 0 {
						return true
					}
				}
			}
			return false
		},
		"formatHost":   config.FormatNginxHost,
		"join":         strings.Join,
		"oauth2Prefix": normalizeOAuth2Prefix,
		"strList": func(val any) []string {
			if val == nil {
				return nil
			}
			switch xs := val.(type) {
			case []string:
				return xs
			case []any:
				out := make([]string, 0, len(xs))
				for _, x := range xs {
					if x != nil {
						out = append(out, fmt.Sprint(x))
					}
				}
				return out
			default:
				return nil
			}
		},
	}
}

func normalizeOAuth2Prefix(val any) string {
	if val == nil {
		return ""
	}
	switch v := val.(type) {
	case bool:
		if v {
			return "/oauth2"
		}
		return ""
	case string:
		s := strings.TrimSpace(v)
		if s == "" || strings.EqualFold(s, "false") || s == "0" {
			return ""
		}
		if strings.EqualFold(s, "true") || s == "1" {
			return "/oauth2"
		}
		s = strings.TrimRight(s, "/")
		if !strings.HasPrefix(s, "/") {
			s = "/" + s
		}
		return s
	default:
		if config.IsTruish(v) {
			return "/oauth2"
		}
		return ""
	}
}

func looksLikeGoTemplate(body string) bool {
	return strings.Contains(body, ".Context") ||
		strings.Contains(body, ".HTTPServers") ||
		strings.Contains(body, ".StreamServers") ||
		strings.Contains(body, "{{/*") ||
		strings.Contains(body, "{{- /*")
}

func looksLikeJinjaTemplate(body string) bool {
	return strings.Contains(body, "{%") ||
		strings.Contains(body, "{#") ||
		strings.Contains(body, "{{ context.") ||
		strings.Contains(body, "{{context.") ||
		strings.Contains(body, "{{ http_servers") ||
		strings.Contains(body, "{{ stream_servers")
}

func isEmptyValue(v any) bool {
	if v == nil {
		return true
	}
	switch x := v.(type) {
	case string:
		return x == ""
	case bool:
		return !x
	case int:
		return x == 0
	case int64:
		return x == 0
	case float64:
		return x == 0
	default:
		return false
	}
}
