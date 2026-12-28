package panel

import (
	"net/http"
	"testing"
)

func TestOfflineRejectsAmbiguousSnapshots(t *testing.T) {
	for _, body := range []string{`{}`, `{"users":null}`, `{"users":[]} {}`, `{"users":[],"error":"not authorized"}`} {
		ts, c := newTestServer(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(body)) })
		if _, err := c.GetUsers(); err == nil {
			t.Errorf("not an authoritative user list: %q", body)
		}
		ts.Close()
	}
	ts, c := newTestServer(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"users":[]}`)) })
	defer ts.Close()
	if u, e := c.GetUsers(); e != nil || u == nil || len(u) != 0 {
		t.Fatal("an explicit empty array must revoke")
	}
}
