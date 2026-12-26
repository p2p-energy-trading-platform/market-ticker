package observability

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestArchiveBacklogAgeMetrics(t *testing.T) {
	metrics := NewArchiveMetrics()

	scrape := func() string {
		response := httptest.NewRecorder()

		metrics.Handler().ServeHTTP(
			response,
			httptest.NewRequest(http.MethodGet, "/metrics", nil),
		)

		if response.Code != http.StatusOK {
			t.Fatalf("unexpected scrape status: %d", response.Code)
		}

		return response.Body.String()
	}

	body := scrape()

	if !strings.Contains(body, "archive_backlog_age_available 0\n") ||
		strings.Contains(body, "archive_backlog_oldest_seconds ") {
		t.Fatal("unknown age must not be reported as zero")
	}

	age := 120 * time.Second

	metrics.SetBacklogAge(&age)

	// Verify the collector retains an independent snapshot.
	age = time.Second

	body = scrape()

	if !strings.Contains(body, "archive_backlog_age_available 1\n") ||
		!strings.Contains(body, "archive_backlog_oldest_seconds 120\n") {
		t.Fatal("incorrect backlog age")
	}

	age = 0
	metrics.SetBacklogAge(&age)

	body = scrape()

	if !strings.Contains(body, "archive_backlog_age_available 1\n") ||
		!strings.Contains(body, "archive_backlog_oldest_seconds 0\n") {
		t.Fatal("empty backlog must report a known zero age")
	}

	metrics.SetBacklogAge(nil)

	body = scrape()

	if !strings.Contains(body, "archive_backlog_age_available 0\n") ||
		strings.Contains(body, "archive_backlog_oldest_seconds ") {
		t.Fatal("stale age remained visible after measurement failure")
	}
}
