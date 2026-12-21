package gogravity_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ApioIoT/gogravity/v2"
)

const (
	testTopic = "my-topic"
	testUuid  = "my-uuid"
)

type recordedRequest struct {
	Method      string
	Path        string
	ContentType string
	Body        string
}

// startServer starts a server which records the requests it receives. It replies to a
// dequeue with dequeueReply, if set, and to anything else with the given status and reply.
func startServer(t *testing.T, dequeueReply string, status int, reply string) (gogravity.Gravity, *[]recordedRequest) {
	t.Helper()

	requests := &[]recordedRequest{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		code, out := status, reply
		if dequeueReply != "" && strings.HasSuffix(r.URL.Path, "/dequeue") {
			code, out = http.StatusOK, dequeueReply
		} else {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read request body: %v", err)
			}
			*requests = append(*requests, recordedRequest{r.Method, r.URL.Path, r.Header.Get("Content-Type"), string(body)})
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		if _, err := io.WriteString(w, out); err != nil {
			t.Errorf("write reply: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	return gogravity.New(gogravity.Config{Uri: server.URL}), requests
}

func newTestServer(t *testing.T, status int, reply string) (gogravity.Gravity, *[]recordedRequest) {
	t.Helper()

	return startServer(t, "", status, reply)
}

// newTestJob returns a job whose methods get the given status and reply. The dequeue
// needed to obtain it is not recorded.
func newTestJob(t *testing.T, status int, reply string) (gogravity.Job, *[]recordedRequest) {
	t.Helper()

	client, requests := startServer(t, `{"status":true,"data":{"uuid":"`+testUuid+`","status":"in_progress"}}`, status, reply)
	job, err := client.Topic(testTopic).FindJob(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	return job, requests
}

func assertRequest(t *testing.T, requests []recordedRequest, method, path, body string) {
	t.Helper()

	if len(requests) != 1 {
		t.Fatalf("got %d requests, want 1", len(requests))
	}

	got := requests[0]
	if got.Method != method || got.Path != path {
		t.Errorf("got %s %s, want %s %s", got.Method, got.Path, method, path)
	}

	if body == "" {
		if got.Body != "" {
			t.Errorf("got body %s, want none", got.Body)
		}
		return
	}

	// Without this header Gravity ignores the body
	if got.ContentType != "application/json" {
		t.Errorf("got content type %q, want application/json", got.ContentType)
	}

	var gotBody, wantBody any
	if err := json.Unmarshal([]byte(got.Body), &gotBody); err != nil {
		t.Fatalf("invalid body %q: %v", got.Body, err)
	}
	if err := json.Unmarshal([]byte(body), &wantBody); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotBody, wantBody) {
		t.Errorf("got body %s, want %s", got.Body, body)
	}
}

func TestPingRequest(t *testing.T) {
	client, requests := newTestServer(t, http.StatusOK, `{}`)

	if err := client.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertRequest(t, *requests, http.MethodGet, "/", "")
}

func TestAddJobRequest(t *testing.T) {
	client, requests := newTestServer(t, http.StatusOK, `{"status":true,"data":{"uuid":"my-uuid","status":"queued","data":{"message":"ciao"}}}`)

	job, err := client.Topic(testTopic).AddJob(context.Background(), []byte(`{"message":"ciao"}`))
	if err != nil {
		t.Fatal(err)
	}
	assertRequest(t, *requests, http.MethodPost, "/topics/my-topic/enqueue", `{"message":"ciao"}`)

	if job.Uuid != testUuid || job.Status != gogravity.QUEUED || string(job.Data) != `{"message":"ciao"}` {
		t.Errorf("unexpected job: %+v", job)
	}
}

func TestFindJobRequest(t *testing.T) {
	client, requests := newTestServer(t, http.StatusOK, `{"status":true,"data":{"uuid":"my-uuid","status":"in_progress"}}`)

	job, err := client.Topic(testTopic).FindJob(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	assertRequest(t, *requests, http.MethodPost, "/topics/my-topic/dequeue", "")

	if job.Uuid != testUuid || job.Status != gogravity.IN_PROGRESS {
		t.Errorf("unexpected job: %+v", job)
	}
}

func TestFindJobNoJob(t *testing.T) {
	client, _ := newTestServer(t, http.StatusNotFound, `{"status":false,"error":{"name":"NotFound"}}`)

	if _, err := client.Topic(testTopic).FindJob(context.Background()); !errors.Is(err, gogravity.ErrNoJob) {
		t.Fatalf("got %v, want ErrNoJob", err)
	}
}

func TestCompleteAndFailRequest(t *testing.T) {
	methods := []struct {
		name, path, key string
		sentinel        error
		call            func(gogravity.Job, ...[]byte) error
	}{
		{"Complete", "/jobs/my-uuid/complete", "output", gogravity.ErrCompleteJob, func(j gogravity.Job, b ...[]byte) error {
			return j.Complete(context.Background(), b...)
		}},
		{"Fail", "/jobs/my-uuid/fail", "error", gogravity.ErrFailJob, func(j gogravity.Job, b ...[]byte) error {
			return j.Fail(context.Background(), b...)
		}},
	}

	for _, m := range methods {
		payloads := []struct {
			name string
			args [][]byte
			body string
		}{
			{"no argument", nil, ""},
			{"nil", [][]byte{nil}, ""},
			{"empty", [][]byte{{}}, ""},
			{"object", [][]byte{[]byte(`{"a":[1,"<b>"]}`)}, `{"` + m.key + `":{"a":[1,"<b>"]}}`},
			{"string", [][]byte{[]byte(`"boom"`)}, `{"` + m.key + `":"boom"}`},
		}

		for _, p := range payloads {
			t.Run(m.name+"/"+p.name, func(t *testing.T) {
				job, requests := newTestJob(t, http.StatusOK, `{"status":true}`)
				if err := m.call(job, p.args...); err != nil {
					t.Fatal(err)
				}
				assertRequest(t, *requests, http.MethodPut, m.path, p.body)
			})
		}

		t.Run(m.name+"/invalid JSON", func(t *testing.T) {
			job, requests := newTestJob(t, http.StatusOK, `{"status":true}`)

			err := m.call(job, []byte("not json"))
			if !errors.Is(err, m.sentinel) {
				t.Errorf("got %v, want %v", err, m.sentinel)
			}
			if m.name == "Fail" && errors.Is(err, gogravity.ErrCompleteJob) {
				t.Errorf("Fail returned ErrCompleteJob: %v", err)
			}
			if len(*requests) != 0 {
				t.Errorf("got %d requests, want none", len(*requests))
			}
		})
	}
}

func TestReturnRequest(t *testing.T) {
	rome := time.FixedZone("CET", 60*60)

	tests := []struct {
		name    string
		options []gogravity.ReturnOptions
		body    string
	}{
		{"no options", nil, ""},
		{"zero options", []gogravity.ReturnOptions{{}}, ""},
		// Gravity compares backoffUntil as a string: it must be UTC, with exactly three decimals
		{"converted to UTC", []gogravity.ReturnOptions{{BackoffUntil: time.Date(2030, 1, 1, 0, 30, 0, 0, rome)}}, `{"backoffUntil":"2029-12-31T23:30:00.000Z"}`},
		{"milliseconds", []gogravity.ReturnOptions{{BackoffUntil: time.Date(2030, 1, 1, 5, 0, 0, 120456789, time.UTC)}}, `{"backoffUntil":"2030-01-01T05:00:00.120Z"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job, requests := newTestJob(t, http.StatusOK, `{"status":true}`)
			if err := job.Return(context.Background(), tt.options...); err != nil {
				t.Fatal(err)
			}
			assertRequest(t, *requests, http.MethodPut, "/jobs/my-uuid/return", tt.body)
		})
	}
}

func TestAddScheduleDelay(t *testing.T) {
	tests := []struct {
		delay time.Duration
		want  string
	}{
		{0, "0"},
		{time.Millisecond, "1"},
		{5 * time.Minute, "300000"},
		{3 * time.Hour, "10800000"},
		{30 * 24 * time.Hour, "2592000000"}, // Over the int32 limit
	}

	for _, tt := range tests {
		t.Run(tt.delay.String(), func(t *testing.T) {
			// Like Gravity, the reply contains the delay
			client, requests := newTestServer(t, http.StatusOK, `{"status":true,"data":{"uuid":"my-uuid","delay":`+tt.want+`}}`)

			uuid, err := client.Topic(testTopic).AddSchedule(context.Background(), gogravity.Schedule{
				Cron:     "0 0 * * * *",
				Timezone: "Europe/Rome",
				Active:   true,
				Delay:    tt.delay,
			})
			if err != nil {
				t.Fatal(err)
			}
			if uuid != testUuid {
				t.Errorf("got uuid %q, want %q", uuid, testUuid)
			}

			// Also checks that the unset optional fields are not sent
			assertRequest(t, *requests, http.MethodPost, "/schedules",
				`{"topic":"my-topic","cron":"0 0 * * * *","cronTimezone":"Europe/Rome","active":true,"scheduleOnce":false,"delay":`+tt.want+`}`)
		})
	}
}

func TestAddScheduleOptionalFields(t *testing.T) {
	client, requests := newTestServer(t, http.StatusOK, `{"status":true,"data":{"uuid":"my-uuid","input":{"hello":"world"}}}`)

	_, err := client.Topic(testTopic).AddSchedule(context.Background(), gogravity.Schedule{
		Cron:        "0 0 * * * *",
		Timezone:    "Europe/Rome",
		Once:        true,
		Uuid:        testUuid,
		Description: "my description",
		Input:       []byte(`{"hello":"world"}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	assertRequest(t, *requests, http.MethodPost, "/schedules",
		`{"uuid":"my-uuid","description":"my description","topic":"my-topic","cron":"0 0 * * * *","cronTimezone":"Europe/Rome","active":false,"scheduleOnce":true,"delay":0,"input":{"hello":"world"}}`)
}

func TestAddScheduleInvalidInput(t *testing.T) {
	client, requests := newTestServer(t, http.StatusOK, `{}`)

	_, err := client.Topic(testTopic).AddSchedule(context.Background(), gogravity.Schedule{Input: []byte("not json")})
	if !errors.Is(err, gogravity.ErrAddSchedule) {
		t.Errorf("got %v, want ErrAddSchedule", err)
	}
	if len(*requests) != 0 {
		t.Errorf("got %d requests, want none", len(*requests))
	}
}

func TestRemoveScheduleRequest(t *testing.T) {
	client, requests := newTestServer(t, http.StatusOK, `{"status":true}`)

	if err := client.Topic(testTopic).RemoveSchedule(context.Background(), testUuid); err != nil {
		t.Fatal(err)
	}
	assertRequest(t, *requests, http.MethodDelete, "/schedules/my-uuid", "")
}

func TestErrorStatus(t *testing.T) {
	ctx := context.Background()

	onClient := func(call func(gogravity.Gravity) error) func(*testing.T, int, string) error {
		return func(t *testing.T, status int, reply string) error {
			client, _ := newTestServer(t, status, reply)
			return call(client)
		}
	}
	onJob := func(call func(gogravity.Job) error) func(*testing.T, int, string) error {
		return func(t *testing.T, status int, reply string) error {
			job, _ := newTestJob(t, status, reply)
			return call(job)
		}
	}

	methods := []struct {
		name     string
		sentinel error
		call     func(*testing.T, int, string) error
	}{
		{"Ping", gogravity.ErrPing, onClient(func(g gogravity.Gravity) error { return g.Ping(ctx) })},
		{"AddJob", gogravity.ErrAddJob, onClient(func(g gogravity.Gravity) error {
			_, err := g.Topic(testTopic).AddJob(ctx, []byte(`{}`))
			return err
		})},
		{"FindJob", gogravity.ErrFindJob, onClient(func(g gogravity.Gravity) error {
			_, err := g.Topic(testTopic).FindJob(ctx)
			return err
		})},
		{"AddSchedule", gogravity.ErrAddSchedule, onClient(func(g gogravity.Gravity) error {
			_, err := g.Topic(testTopic).AddSchedule(ctx, gogravity.Schedule{})
			return err
		})},
		{"RemoveSchedule", gogravity.ErrRemoveSchedule, onClient(func(g gogravity.Gravity) error {
			return g.Topic(testTopic).RemoveSchedule(ctx, testUuid)
		})},
		{"Complete", gogravity.ErrCompleteJob, onJob(func(j gogravity.Job) error { return j.Complete(ctx) })},
		{"Fail", gogravity.ErrFailJob, onJob(func(j gogravity.Job) error { return j.Fail(ctx) })},
		{"Return", gogravity.ErrReturnJob, onJob(func(j gogravity.Job) error { return j.Return(ctx) })},
	}

	replies := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"400 with details", http.StatusBadRequest, `{"status":false,"error":{"name":"BadRequest","message":"wrong value"}}`, "BadRequest: wrong value"},
		{"500 without JSON", http.StatusInternalServerError, `oops`, ""},
	}

	for _, m := range methods {
		for _, r := range replies {
			t.Run(m.name+"/"+r.name, func(t *testing.T) {
				err := m.call(t, r.status, r.body)
				if !errors.Is(err, m.sentinel) {
					t.Fatalf("got %v, want %v", err, m.sentinel)
				}
				if !strings.Contains(err.Error(), r.want) {
					t.Errorf("got %q, want it to contain %q", err, r.want)
				}
			})
		}
	}
}

func TestTimeout(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		<-release
	}))
	defer server.Close()
	defer close(release)

	client := gogravity.New(gogravity.Config{Uri: server.URL, Timeout: 50 * time.Millisecond})

	done := make(chan error, 1)
	go func() { done <- client.Ping(context.Background()) }()

	select {
	case err := <-done:
		if !errors.Is(err, gogravity.ErrPing) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v, want ErrPing and DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the call did not time out")
	}
}
