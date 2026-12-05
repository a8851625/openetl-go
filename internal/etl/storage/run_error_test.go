package storage

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestSafeRunErrorCredentialsAndBound(t *testing.T) {
	for _, raw := range []string{"target https://user:pass@host/path", "user:pass@tcp(db:3306)/etl", "password='pass' token=credential", "plugin echoed credential"} {
		detail := SafeRunError(RunError{LastError: raw, LastErrorRemediation: raw}, "credential")
		if strings.Contains(detail.LastError, "pass") || strings.Contains(detail.LastError, "credential") || strings.Contains(detail.LastErrorRemediation, "credential") {
			t.Fatalf("credential leaked: %+v", detail)
		}
	}
	detail := SafeRunError(RunError{LastError: strings.Repeat("错", 4000)})
	if len(detail.LastError) > 8220 || !utf8.ValidString(detail.LastError) || !strings.HasSuffix(detail.LastError, "[truncated]") {
		t.Fatalf("invalid bound: length %d", len(detail.LastError))
	}
}
