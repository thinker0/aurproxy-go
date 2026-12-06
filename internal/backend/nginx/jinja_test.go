package nginx

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thinker0/aurproxy-go/internal/config"
)

func TestJinja2TemplateBasicAndInPlaceReload(t *testing.T) {
	dir := t.TempDir()
	jinjaPath := filepath.Join(dir, "legacy.template")
	bodyV1 := "worker_processes {{ context.worker_processes or 16 }};\n{% if context.enabled %}\nevents {}\n{% endif %}\n"
	if err := os.WriteFile(jinjaPath, []byte(bodyV1), 0o644); err != nil {
		t.Fatal(err)
	}

	r, err := NewRenderer()
	if err != nil {
		t.Fatal(err)
	}
	data := TemplateData{
		Context: map[string]any{
			"worker_processes": float64(8),
			"enabled":          true,
		},
	}
	out1, err := r.Render(jinjaPath, data)
	if err != nil {
		t.Fatalf("Render Jinja2 v1: %v", err)
	}
	if !strings.Contains(out1, "worker_processes 8;") || !strings.Contains(out1, "events {}") {
		t.Fatalf("unexpected Jinja2 v1 output:\n%s", out1)
	}

	// Overwrite same path in place; same Renderer must pick up v2 immediately.
	bodyV2 := "worker_processes {{ context.worker_processes or 16 }}; # v2\n"
	if err := os.WriteFile(jinjaPath, []byte(bodyV2), 0o644); err != nil {
		t.Fatal(err)
	}
	out2, err := r.Render(jinjaPath, data)
	if err != nil {
		t.Fatalf("Render Jinja2 v2: %v", err)
	}
	if strings.TrimSpace(out2) != "worker_processes 8; # v2" {
		t.Fatalf("expected updated Jinja2 v2 output, got %q", out2)
	}
}

func TestJinja2InvalidSyntaxReturnsError(t *testing.T) {
	dir := t.TempDir()
	badPath := filepath.Join(dir, "broken.template")
	if err := os.WriteFile(badPath, []byte("{% if context.enabled %}unclosed"), 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := NewRenderer()
	if err != nil {
		t.Fatal(err)
	}
	if err := r.ValidateTemplate(badPath); err == nil {
		t.Fatalf("expected parse error for unclosed Jinja2 if block")
	}
}

func TestJinja2PythonNginxTemplateGoldenParity(t *testing.T) {
	// Verify the real Python aurproxy Jinja2 template renders all 3 golden configs
	// identically to Python Jinja2 output when available in sibling checkout.
	pythonTemplate := filepath.Join("..", "..", "..", "..", "aurproxy", "templates", "nginx", "nginx.conf.template")
	if _, err := os.Stat(pythonTemplate); err != nil {
		t.Skipf("sibling Python aurproxy template not present at %s", pythonTemplate)
	}

	goldenDir := filepath.Join("..", "..", "..", "testdata", "golden")
	cases := []string{"http_basic", "http_full", "stream_basic"}

	for _, tc := range cases {
		t.Run(tc, func(t *testing.T) {
			rawJSON, err := os.ReadFile(filepath.Join(goldenDir, tc+".json"))
			if err != nil {
				t.Fatalf("read golden json: %v", err)
			}
			wantConf, err := os.ReadFile(filepath.Join(goldenDir, tc+".nginx.conf"))
			if err != nil {
				t.Fatalf("read golden conf: %v", err)
			}

			var cfg config.ProxyConfig
			if err := json.Unmarshal(rawJSON, &cfg); err != nil {
				t.Fatalf("unmarshal golden json: %v", err)
			}
			cfg.TemplateFile = pythonTemplate

			var servers []ServerBinding
			for _, sc := range cfg.Servers {
				useSSL := false
				for _, p := range sc.Ports {
					if p.UseSSL {
						useSSL = true
					}
				}
				sb := ServerBinding{
					Config: sc,
					Slug:   config.ServerSlug(sc.Hosts, sc.Ports),
					UseSSL: useSSL,
				}
				for _, rc := range sc.Routes {
					var sourceSlugs []string
					var eps []config.ProxyEndpoint
					for _, src := range rc.Sources {
						name := config.ToString(src["name"])
						host := config.ToString(src["host"])
						port, _ := config.ToInt(src["port"])
						sourceSlugs = append(sourceSlugs, name+"__"+host+"__"+config.ToString(port))
						if name != "unstarted-placeholder" {
							eps = append(eps, config.ProxyEndpoint{
								Host:   host,
								Port:   port,
								Weight: 10000,
								Audit:  config.AuditItem{Name: "audit", Value: "Weight adjustment delayed."},
							})
						}
					}
					sb.Routes = append(sb.Routes, RouteBinding{
						Config: rc,
						Group: &stubGroup{
							slug:      config.SourceGroupSlug(sourceSlugs),
							endpoints: eps,
						},
					})
				}
				for _, stc := range sc.Streams {
					var sourceSlugs []string
					var eps []config.ProxyEndpoint
					for _, src := range stc.Sources {
						name := config.ToString(src["name"])
						host := config.ToString(src["host"])
						port, _ := config.ToInt(src["port"])
						sourceSlugs = append(sourceSlugs, name+"__"+host+"__"+config.ToString(port))
						eps = append(eps, config.ProxyEndpoint{
							Host:   host,
							Port:   port,
							Weight: 10000,
							Audit:  config.AuditItem{Name: "audit", Value: "Weight adjustment delayed."},
						})
					}
					sb.Streams = append(sb.Streams, StreamBinding{
						Group: &stubGroup{
							slug:      config.SourceGroupSlug(sourceSlugs),
							endpoints: eps,
						},
					})
				}
				servers = append(servers, sb)
			}

			backend, err := NewBackend(&cfg, servers, nil, nil, nil)
			if err != nil {
				t.Fatalf("NewBackend with Jinja2 template: %v", err)
			}
			gotConf, err := backend.Render()
			if err != nil {
				t.Fatalf("Render Jinja2 template: %v", err)
			}

			gotLines := normalizeDirectives(gotConf)
			wantLines := normalizeDirectives(string(wantConf))
			if len(gotLines) != len(wantLines) {
				t.Fatalf("directive count mismatch: got %d, want %d\nGOT:\n%s\nWANT:\n%s",
					len(gotLines), len(wantLines), strings.Join(gotLines, "\n"), strings.Join(wantLines, "\n"))
			}
			for i := range wantLines {
				if gotLines[i] != wantLines[i] {
					t.Fatalf("directive[%d] mismatch:\n got: %q\nwant: %q", i, gotLines[i], wantLines[i])
				}
			}
		})
	}
}
