package storage

import (
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"
)

var runCredentialPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://)[^\s/@]+:[^\s/@]*@`),
	regexp.MustCompile(`(?i)[^\s:()]+:[^\s@]*@(?:tcp|unix)\(`),
	regexp.MustCompile(`(?i)\b(password|passwd|pwd|token|secret|authorization|api[_-]?key)\s*[:=]\s*(?:"[^"]*"|'[^']*'|[^\s,;]+)`),
}

// SafeRunError keeps diagnostic text bounded and removes credentials before
// persistence. Callers pass descriptor-resolved secret values as well because
// plugins may report credentials without any field name or DSN syntax.
func SafeRunError(detail RunError, secrets ...string) RunError {
	sort.Slice(secrets, func(i, j int) bool { return len(secrets[i]) > len(secrets[j]) })
	clean := func(value string) string {
		for _, secret := range secrets {
			if secret != "" {
				value = strings.ReplaceAll(value, secret, "[redacted]")
			}
		}
		for _, pattern := range runCredentialPatterns {
			value = pattern.ReplaceAllString(value, "[redacted]")
		}
		if len(value) > 8192 {
			value = value[:8192]
			for !utf8.ValidString(value) {
				value = value[:len(value)-1]
			}
			value += "…[truncated]"
		}
		return value
	}
	detail.LastError = clean(detail.LastError)
	detail.LastErrorCode = clean(detail.LastErrorCode)
	detail.LastErrorRemediation = clean(detail.LastErrorRemediation)
	return detail
}
