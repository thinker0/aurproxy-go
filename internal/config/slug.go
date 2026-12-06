package config

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"

	"golang.org/x/text/unicode/norm"
)

var nonAlnumRe = regexp.MustCompile(`[^a-z0-9]+`)

// Slugify matches Python tellapart.aurproxy.util.slugify:
// NFKD normalization -> ASCII drop -> lowercase -> non-alnum to '_' -> trim '_' + '_' + sha256(raw).
func Slugify(s string) string {
	nfkd := norm.NFKD.String(s)
	var ascii strings.Builder
	ascii.Grow(len(nfkd))
	for i := 0; i < len(nfkd); i++ {
		if nfkd[i] < 0x80 {
			ascii.WriteByte(nfkd[i])
		}
	}
	lower := strings.ToLower(ascii.String())
	cleaned := strings.Trim(nonAlnumRe.ReplaceAllString(lower, "_"), "_")
	sum := sha256.Sum256([]byte(s))
	return fmt.Sprintf("%s_%s", cleaned, hex.EncodeToString(sum[:]))
}

// ServerSlug matches Python ProxyServer.slug.
func ServerSlug(hosts []string, ports []Port) string {
	var hostsPart string
	if len(hosts) > 0 {
		parts := make([]string, len(hosts))
		for i, h := range hosts {
			parts[i] = Slugify(h)
		}
		hostsPart = strings.Join(parts, "__")
	}

	portParts := make([]string, len(ports))
	for i, p := range ports {
		portParts[i] = Slugify(p.String())
	}
	portsPart := strings.Join(portParts, "__")

	var b strings.Builder
	b.WriteString("s__")
	if hostsPart != "" {
		b.WriteString(hostsPart)
		b.WriteString("__")
	}
	if portsPart != "" {
		b.WriteString(portsPart)
		b.WriteString("__")
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}

// SourceGroupSlug matches Python SourceGroupManager.slug.
func SourceGroupSlug(sourceSlugs []string) string {
	sum := sha256.Sum256([]byte(strings.Join(sourceSlugs, "__")))
	return hex.EncodeToString(sum[:])
}
