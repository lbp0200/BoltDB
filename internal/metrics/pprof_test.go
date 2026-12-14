package metrics

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAttachPprof_RequiresAuth(t *testing.T) {
	mux := http.NewServeMux()
	AttachPprof(mux, "user", "pass")

	cases := []struct {
		name string
		user string
		pass string
		want int
	}{
		{"no auth", "", "", http.StatusUnauthorized},
		{"wrong password", "user", "nope", http.StatusUnauthorized},
		{"wrong user", "nope", "pass", http.StatusUnauthorized},
		{"ok", "user", "pass", http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
			if tc.user != "" || tc.pass != "" {
				req.SetBasicAuth(tc.user, tc.pass)
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d", rec.Code, tc.want)
			}
		})
	}
}

func TestAttachPprof_NamedProfile(t *testing.T) {
	mux := http.NewServeMux()
	AttachPprof(mux, "user", "pass")

	req := httptest.NewRequest(http.MethodGet, "/debug/pprof/goroutine?debug=1", nil)
	req.SetBasicAuth("user", "pass")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if rec.Body.Len() == 0 {
		t.Fatal("expected non-empty goroutine profile")
	}
}

func TestAttachHTTP_PprofNotMountedByDefault(t *testing.T) {
	mux := http.NewServeMux()
	AttachHTTP(mux, NewCollector())

	req := httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 (pprof must be opt-in)", rec.Code)
	}
}
