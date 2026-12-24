package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/d-kundariya/job-processor/internal/job"
	"github.com/d-kundariya/job-processor/internal/metrics"
	"github.com/d-kundariya/job-processor/internal/queue"
	"github.com/d-kundariya/job-processor/internal/store"
)

func newTestServer(t *testing.T) (*httptest.Server, *queue.MemoryBroker) {
	t.Helper()
	b := queue.NewMemoryBroker()
	reg := prometheus.NewRegistry()
	s := NewServer(b, store.NewMemoryStatus(), store.NewMemoryLedger(), metrics.New(reg), reg,
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(s.Routes())
	t.Cleanup(ts.Close)
	return ts, b
}

func post(t *testing.T, url, body string, headers map[string]string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func get(t *testing.T, url string) *http.Response {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestEnqueueAndGetJob(t *testing.T) {
	ts, b := newTestServer(t)

	resp := post(t, ts.URL+"/v1/jobs", `{"type":"email.send","payload":{"to":"a@b.c"}}`,
		map[string]string{"Idempotency-Key": "welcome-123"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var out map[string]string
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if out["id"] == "" || out["idempotency_key"] != "welcome-123" {
		t.Fatalf("bad response %v", out)
	}

	if s, _ := b.Stats(context.Background()); s.Ready != 1 {
		t.Fatalf("job not enqueued: %+v", s)
	}

	var rec job.Record
	_ = json.NewDecoder(get(t, ts.URL+"/v1/jobs/"+out["id"]).Body).Decode(&rec)
	if rec.Status != job.StatusQueued {
		t.Fatalf("status = %s", rec.Status)
	}
}

func TestEnqueueValidation(t *testing.T) {
	ts, _ := newTestServer(t)
	cases := map[string]string{
		"missing type":   `{"payload":{}}`,
		"not json":       `{`,
		"unknown field":  `{"type":"demo","bogus":1}`,
		"payload string": `{"type":"demo","payload":"x"`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if resp := post(t, ts.URL+"/v1/jobs", body, nil); resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", resp.StatusCode)
			}
		})
	}
}

func TestUnknownJobIs404(t *testing.T) {
	ts, _ := newTestServer(t)
	if resp := get(t, ts.URL+"/v1/jobs/nope"); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestDLQListAndReplay(t *testing.T) {
	ts, b := newTestServer(t)
	ctx := context.Background()
	j := job.New("demo", nil, "")
	_ = b.Enqueue(ctx, j)
	d, _ := b.Dequeue(ctx, "c", time.Second)
	_ = b.DeadLetter(ctx, d, "boom")

	resp := get(t, ts.URL+"/v1/dlq")
	var list struct {
		Count int                `json:"count"`
		Items []queue.DeadLetter `json:"items"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&list)
	if list.Count != 1 || list.Items[0].Reason != "boom" {
		t.Fatalf("dlq = %+v", list)
	}

	if r := post(t, ts.URL+"/v1/dlq/"+j.ID+"/replay", "", nil); r.StatusCode != http.StatusAccepted {
		t.Fatalf("replay status = %d", r.StatusCode)
	}
	if r := post(t, ts.URL+"/v1/dlq/"+j.ID+"/replay", "", nil); r.StatusCode != http.StatusNotFound {
		t.Fatalf("second replay status = %d, want 404", r.StatusCode)
	}
}

func TestMetricsEndpointExposesCounters(t *testing.T) {
	ts, _ := newTestServer(t)
	post(t, ts.URL+"/v1/jobs", `{"type":"demo"}`, nil)
	resp := get(t, ts.URL+"/metrics")
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), `jobs_enqueued_total{type="demo"} 1`) {
		t.Fatalf("metric missing from /metrics:\n%s", body)
	}
}
