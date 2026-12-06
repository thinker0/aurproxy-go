package nginx

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/thinker0/aurproxy-go/internal/metrics"
)

var (
	activeConnRe   = regexp.MustCompile(`Active connections:\s*(\d+)`)
	serverTotalsRe = regexp.MustCompile(`^(\d+)\s+(\d+)\s+(\d+)`)
	serverStatusRe = regexp.MustCompile(`Reading:\s*(\d+)\s+Writing:\s*(\d+)\s+Waiting:\s*(\d+)`)
)

// StatsScraper polls Nginx stub_status and updates Prometheus gauges.
type StatsScraper struct {
	url     string
	client  *http.Client
	metrics *metrics.Metrics
	logger  *slog.Logger
}

const maxStatsBodyBytes = 64 << 10 // 64 KiB cap

// NewStatsScraper creates a StatsScraper targeting http://127.0.0.1:<port>/aurproxy/status.
func NewStatsScraper(port int, m *metrics.Metrics, logger *slog.Logger) *StatsScraper {
	if logger == nil {
		logger = slog.Default()
	}
	return &StatsScraper{
		url: fmt.Sprintf("http://127.0.0.1:%d/aurproxy/status", port),
		client: &http.Client{
			Timeout: 3 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Transport: &http.Transport{
				MaxIdleConns:        2,
				MaxIdleConnsPerHost: 2,
				IdleConnTimeout:     30 * time.Second,
			},
		},
		metrics: m,
		logger:  logger,
	}
}

// NewStatsScraperWithURL creates a StatsScraper with an explicit URL (useful in tests).
func NewStatsScraperWithURL(url string, m *metrics.Metrics, logger *slog.Logger) *StatsScraper {
	s := NewStatsScraper(0, m, logger)
	s.url = url
	return s
}

// Publish fetches stub_status once and records all 7 Nginx metrics.
func (s *StatsScraper) Publish(ctx context.Context) error {
	if s.metrics == nil {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.url, nil)
	if err != nil {
		return err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		s.logger.Warn("failed to fetch nginx metrics", "url", s.url, "error", err)
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxStatsBodyBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		s.logger.Error("failed to fetch nginx metrics", "url", s.url, "status_code", resp.StatusCode)
		return fmt.Errorf("unexpected status code %d", resp.StatusCode)
	}

	var lines []string
	scanner := bufio.NewScanner(io.LimitReader(resp.Body, maxStatsBodyBytes))
	for scanner.Scan() && len(lines) < 32 {
		line := strings.TrimSpace(scanner.Text())
		if line != "" {
			lines = append(lines, line)
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if len(lines) < 4 {
		return fmt.Errorf("unexpected stub_status line count: %d", len(lines))
	}

	if m := activeConnRe.FindStringSubmatch(lines[0]); len(m) == 2 {
		if v, err := strconv.ParseFloat(m[1], 64); err == nil {
			s.metrics.NginxActiveConnections.Set(v)
		}
	}
	if m := serverTotalsRe.FindStringSubmatch(lines[2]); len(m) == 4 {
		if v, err := strconv.ParseFloat(m[1], 64); err == nil {
			s.metrics.NginxTotalAccepts.Set(v)
		}
		if v, err := strconv.ParseFloat(m[2], 64); err == nil {
			s.metrics.NginxTotalHandled.Set(v)
		}
		if v, err := strconv.ParseFloat(m[3], 64); err == nil {
			s.metrics.NginxTotalRequests.Set(v)
		}
	}
	if m := serverStatusRe.FindStringSubmatch(lines[3]); len(m) == 4 {
		if v, err := strconv.ParseFloat(m[1], 64); err == nil {
			s.metrics.NginxReading.Set(v)
		}
		if v, err := strconv.ParseFloat(m[2], 64); err == nil {
			s.metrics.NginxWriting.Set(v)
		}
		if v, err := strconv.ParseFloat(m[3], 64); err == nil {
			s.metrics.NginxWaiting.Set(v)
		}
	}
	return nil
}
