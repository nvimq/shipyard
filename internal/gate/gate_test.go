package gate

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nvimq/shipyard/internal/config"
)

// fakeProm answers instant queries with the next value from values (repeating
// the last one); "nodata" returns an empty vector, "error" an API error.
type fakeProm struct {
	mu      sync.Mutex
	values  []string
	calls   atomic.Int32
	queries []string
}

func (f *fakeProm) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/api/v1/query" {
		http.NotFound(w, r)
		return
	}
	n := int(f.calls.Add(1)) - 1
	f.mu.Lock()
	f.queries = append(f.queries, r.URL.Query().Get("query"))
	v := f.values[min(n, len(f.values)-1)]
	f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch v {
	case "nodata":
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
	case "error":
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"status":"error","errorType":"bad_data","error":"parse error"}`)
	case "scalar":
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"scalar","result":[1700000000,"0.001"]}}`)
	default:
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"pod":"a"},"value":[1700000000,%q]}]}}`, v)
	}
}

func gate(op string, threshold float64, forDur time.Duration) config.Gate {
	return config.Gate{
		Name: "errors", Query: `ratio{service="{{ .Service }}",version="{{ .Version }}"}`,
		Op: op, Threshold: threshold, For: forDur, Interval: 10 * time.Millisecond, OnNoData: "fail",
	}
}

func run(t *testing.T, values []string, g config.Gate) (*fakeProm, error) {
	t.Helper()
	fp := &fakeProm{values: values}
	srv := httptest.NewServer(fp)
	t.Cleanup(srv.Close)
	e := New(srv.URL, time.Second)
	err := e.Evaluate(context.Background(), g, Vars{Service: "api", Version: "1.2"}, nil)
	return fp, err
}

func TestGatePassesWhenConditionHolds(t *testing.T) {
	fp, err := run(t, []string{"0.001"}, gate("<", 0.01, 50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if fp.calls.Load() < 3 {
		t.Fatalf("expected repeated sampling over the window, got %d calls", fp.calls.Load())
	}
	if q := fp.queries[0]; q != `ratio{service="api",version="1.2"}` {
		t.Fatalf("query not rendered: %s", q)
	}
}

func TestGateFailsFastOnBreach(t *testing.T) {
	fp, err := run(t, []string{"0.001", "0.5"}, gate("<", 0.01, time.Minute))
	var breach *BreachError
	if !errors.As(err, &breach) || !strings.Contains(breach.Detail, "0.5") {
		t.Fatalf("err = %v", err)
	}
	if fp.calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2 (fail on first breach)", fp.calls.Load())
	}
}

func TestGateNoData(t *testing.T) {
	_, err := run(t, []string{"nodata"}, gate("<", 0.01, 0))
	var breach *BreachError
	if !errors.As(err, &breach) {
		t.Fatalf("no data should fail by default: %v", err)
	}
	g := gate("<", 0.01, 0)
	g.OnNoData = "pass"
	if _, err := run(t, []string{"nodata"}, g); err != nil {
		t.Fatalf("onNoData=pass: %v", err)
	}
	if _, err := run(t, []string{"NaN"}, gate("<", 0.01, 0)); !errors.As(err, &breach) {
		t.Fatalf("NaN should count as no data: %v", err)
	}
}

func TestGateToleratesTransientQueryErrors(t *testing.T) {
	if _, err := run(t, []string{"error", "error", "0.001"}, gate("<", 0.01, 30*time.Millisecond)); err != nil {
		t.Fatalf("two errors then ok should pass: %v", err)
	}
	_, err := run(t, []string{"error"}, gate("<", 0.01, time.Minute))
	var breach *BreachError
	if !errors.As(err, &breach) || !strings.Contains(breach.Detail, "prometheus unavailable") {
		t.Fatalf("persistent errors should fail closed: %v", err)
	}
}

func TestScalarResult(t *testing.T) {
	if _, err := run(t, []string{"scalar"}, gate("<=", 0.001, 0)); err != nil {
		t.Fatal(err)
	}
}

func TestOperators(t *testing.T) {
	cases := []struct {
		v, t float64
		op   string
		want bool
	}{
		{1, 2, "<", true}, {2, 2, "<", false}, {2, 2, "<=", true}, {3, 2, ">", true},
		{2, 2, ">=", true}, {2, 2, "==", true}, {1, 2, "!=", true}, {1, 2, "~", false},
	}
	for _, c := range cases {
		if got := compare(c.v, c.op, c.t); got != c.want {
			t.Errorf("%g %s %g = %v", c.v, c.op, c.t, got)
		}
	}
}

func TestEvaluateAllCancelsOthersOnBreach(t *testing.T) {
	good := &fakeProm{values: []string{"0.001"}}
	bad := &fakeProm{values: []string{"0.9"}}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/query", func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Query().Get("query"), "bad") {
			bad.ServeHTTP(w, r)
			return
		}
		good.ServeHTTP(w, r)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	g1 := gate("<", 0.01, time.Hour)
	g1.Name, g1.Query = "slow-good", "good"
	g2 := gate("<", 0.01, time.Hour)
	g2.Name, g2.Query, g2.InitialDelay = "bad", "bad", 20*time.Millisecond

	start := time.Now()
	err := New(srv.URL, time.Second).EvaluateAll(context.Background(), []config.Gate{g1, g2}, Vars{}, nil)
	var breach *BreachError
	if !errors.As(err, &breach) || breach.Gate != "bad" {
		t.Fatalf("err = %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("good gate was not cancelled")
	}
}

func TestBadTemplate(t *testing.T) {
	g := gate("<", 1, 0)
	g.Query = "{{ .Nope }}"
	if _, err := run(t, []string{"0"}, g); err == nil || !strings.Contains(err.Error(), "template") {
		t.Fatalf("err = %v", err)
	}
}
