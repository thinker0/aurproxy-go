package nginx

import (
	"bytes"
	_ "embed"
	"fmt"
	"os"
	"strings"
	"sync"
	"text/template"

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

// Renderer compiles, caches, and executes Go text/template Nginx templates.
type Renderer struct {
	mu    sync.RWMutex
	cache map[string]*template.Template
}

// NewRenderer creates a new Renderer preloaded with the embedded default template.
func NewRenderer() (*Renderer, error) {
	tmpl, err := parseTemplate("default", defaultTemplateContent)
	if err != nil {
		return nil, fmt.Errorf("failed to parse embedded nginx template: %w", err)
	}
	return &Renderer{
		cache: map[string]*template.Template{
			"":                     tmpl,
			DefaultTemplatePath:    tmpl,
			AltDefaultTemplatePath: tmpl,
		},
	}, nil
}

// ValidateTemplate eagerly loads and parses templatePath at startup (fail-fast before LB registration).
func (r *Renderer) ValidateTemplate(templatePath string) error {
	_, err := r.getTemplate(templatePath)
	return err
}

// Render renders templatePath (using embedded template for "" or legacy DefaultTemplatePath).
func (r *Renderer) Render(templatePath string, data TemplateData) (string, error) {
	tmpl, err := r.getTemplate(templatePath)
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("failed to execute nginx template: %w", err)
	}
	return buf.String(), nil
}

func (r *Renderer) getTemplate(templatePath string) (*template.Template, error) {
	r.mu.RLock()
	tmpl, ok := r.cache[templatePath]
	r.mu.RUnlock()
	if ok {
		return tmpl, nil
	}

	raw, err := os.ReadFile(templatePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read template %q: %w", templatePath, err)
	}
	body := string(raw)
	parsed, err := parseTemplate(templatePath, body)
	if err != nil {
		if looksLikeJinjaTemplate(body) {
			return nil, fmt.Errorf("failed to parse template %q (appears to be a Jinja2 template; aurproxy-go requires Go text/template syntax or omit template_file to use the built-in template): %w", templatePath, err)
		}
		return nil, fmt.Errorf("failed to parse template %q: %w", templatePath, err)
	}
	r.mu.Lock()
	r.cache[templatePath] = parsed
	r.mu.Unlock()
	return parsed, nil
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
		"formatHost": config.FormatNginxHost,
		"join":       strings.Join,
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

func looksLikeJinjaTemplate(body string) bool {
	return strings.Contains(body, "{%") || strings.Contains(body, "{{ context.") || strings.Contains(body, "{{context.")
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
