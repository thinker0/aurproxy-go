package config

import (
	"fmt"
	"net/netip"
	"regexp"
	"strings"
)

var hostnameRe = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(\.[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*\.?$`)

// ValidateHost ensures a discovered or configured backend host is a valid IPv4/IPv6
// address or RFC-1123 hostname, preventing Nginx directive injection and URL/SSRF injection.
func ValidateHost(host string) error {
	if host == "" || len(host) > 253 {
		return fmt.Errorf("invalid host %q: empty or exceeds 253 chars", host)
	}
	if strings.ContainsAny(host, " \t\r\n;{}#/@?\\[]'\"\x00") {
		return fmt.Errorf("invalid host %q: contains forbidden characters", host)
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return nil
	}
	if !hostnameRe.MatchString(host) {
		return fmt.Errorf("invalid host %q: not a valid IP or RFC-1123 hostname", host)
	}
	return nil
}

// FormatNginxHost formats a validated host for Nginx upstream server directives,
// wrapping raw IPv6 literals in square brackets.
func FormatNginxHost(host string) string {
	if addr, err := netip.ParseAddr(host); err == nil && addr.Is6() {
		return "[" + addr.String() + "]"
	}
	return host
}

// ValidateNginxToken ensures a config value interpolated into nginx.conf cannot break out
// of its directive (blocks CR, LF, NUL, ';', '{', '}').
func ValidateNginxToken(field, val string) error {
	if strings.ContainsAny(val, "\r\n\x00;{}") {
		return fmt.Errorf("invalid %s: contains forbidden nginx directive characters", field)
	}
	return nil
}

func validateContextMap(prefix string, ctx map[string]any) error {
	for k, v := range ctx {
		if err := ValidateNginxToken(prefix+"."+k+" key", k); err != nil {
			return err
		}
		if err := validateContextValue(prefix+"."+k, v); err != nil {
			return err
		}
	}
	return nil
}

func validateContextValue(path string, v any) error {
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case string:
		return ValidateNginxToken(path, x)
	case bool, int, int64, float64:
		return nil
	case []string:
		for i, s := range x {
			if err := ValidateNginxToken(fmt.Sprintf("%s[%d]", path, i), s); err != nil {
				return err
			}
		}
		return nil
	case []any:
		for i, item := range x {
			if err := validateContextValue(fmt.Sprintf("%s[%d]", path, i), item); err != nil {
				return err
			}
		}
		return nil
	case map[string]any:
		return validateContextMap(path, x)
	default:
		return ValidateNginxToken(path, fmt.Sprint(x))
	}
}
