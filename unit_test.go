package gogravity_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ApioIoT/gogravity/v2"
)

const (
	GRAVITY_URL   = "http://localhost:7001"
	GRAVITY_TOPIC = "first-topic"
)

type payload struct {
	Message string `json:"message"`
}

func TestPing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client := gogravity.New(gogravity.Config{Uri: GRAVITY_URL})

	if err := client.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestEnqueue(t *testing.T) {
	ctx := context.Background()
	client := gogravity.New(gogravity.Config{Uri: GRAVITY_URL})

	topic, err := client.Topic(ctx, GRAVITY_TOPIC)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := topic.Enqueue(ctx, payload{Message: "Job for complete"}); err != nil {
		t.Fatal(err)
	}
	if _, err := topic.Enqueue(ctx, payload{Message: "Job for fail"}); err != nil {
		t.Fatal(err)
	}
	if _, err := topic.Enqueue(ctx, payload{Message: "Job for read"}); err != nil {
		t.Fatal(err)
	}
}

func TestComplete(t *testing.T) {
	ctx := context.Background()
	client := gogravity.New(gogravity.Config{Uri: GRAVITY_URL})

	topic, err := client.Topic(ctx, GRAVITY_TOPIC, true)
	if err != nil {
		t.Fatal(err)
	}

	job, err := topic.TryDequeue(ctx)
	if err != nil {
		if errors.Is(err, gogravity.ErrNoJob) {
			return
		}

		t.Fatal(err)
	}

	if err := client.Complete(ctx, job); err != nil {
		t.Fatal(err)
	}
}

func TestFail(t *testing.T) {
	ctx := context.Background()
	client := gogravity.New(gogravity.Config{Uri: GRAVITY_URL})

	topic, err := client.Topic(ctx, GRAVITY_TOPIC)
	if err != nil {
		t.Fatal(err)
	}

	job, err := topic.TryDequeue(ctx)
	if err != nil {
		if errors.Is(err, gogravity.ErrNoJob) {
			return
		}

		t.Fatal(err)
	}

	if err := client.Fail(ctx, job); err != nil {
		t.Fatal(err)
	}
}

func TestTryDequeue(t *testing.T) {
	ctx := context.Background()
	client := gogravity.New(gogravity.Config{Uri: GRAVITY_URL})

	topic, err := client.Topic(ctx, GRAVITY_TOPIC)
	if err != nil {
		t.Fatal(err)
	}

	job, err := topic.TryDequeue(ctx)
	if err != nil {
		if errors.Is(err, gogravity.ErrNoJob) {
			return
		}
		t.Fatal(err)
	}

	var data payload
	if err := json.Unmarshal(job.Data, &data); err != nil {
		t.Fatal(err)
	}

	if !strings.HasPrefix(data.Message, "Job") {
		t.Fatal("Invalid read data")
	}
}

func TestSchedule(t *testing.T) {
	ctx := context.Background()
	client := gogravity.New(gogravity.Config{Uri: GRAVITY_URL})

	topic, err := client.Topic(ctx, GRAVITY_TOPIC)
	if err != nil {
		t.Fatal(err)
	}

	schedule := gogravity.Schedule{
		Cron:     "*/5 * * * * *",
		Timezone: "Europe/Rome",
		Active:   true,
		Once:     false,
		Delay:    0,
	}

	scheduleUuid, err := topic.AddSchedule(ctx, schedule)
	if err != nil {
		t.Fatal(err)
	}

	if err := topic.RemoveSchedule(ctx, scheduleUuid); err != nil {
		t.Fatal(err)
	}
}
