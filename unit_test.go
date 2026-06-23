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

type jobData struct {
	Message string `json:"message"`
}

func Test(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client := gogravity.New(gogravity.Config{Uri: GRAVITY_URL})
	topic := client.Topic(GRAVITY_TOPIC)

	t.Run("Ping", func(t *testing.T) {
		if err := client.Ping(ctx); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("Enqueue", func(t *testing.T) {
		jobs := []jobData{
			{Message: "Job for complete"},
			{Message: "Job for fail"},
			{Message: "Job for read"},
		}

		for _, job := range jobs {
			b, err := json.Marshal(job)
			if err != nil {
				t.Fatal(err)
			}

			if _, err := topic.Enqueue(context.Background(), b); err != nil {
				t.Fatal(err)
			}
		}
	})

	t.Run("Complete", func(t *testing.T) {
		job, err := topic.TryDequeue(context.Background())
		if err != nil {
			if errors.Is(err, gogravity.ErrNoJob) {
				return
			}

			t.Fatal(err)
		}

		if err := client.Complete(context.Background(), job); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("Fail", func(t *testing.T) {
		job, err := topic.TryDequeue(context.Background())
		if err != nil {
			if errors.Is(err, gogravity.ErrNoJob) {
				return
			}

			t.Fatal(err)
		}

		if err := client.Fail(context.Background(), job); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("TryDequeue", func(t *testing.T) {
		job, err := topic.TryDequeue(context.Background())
		if err != nil {
			if errors.Is(err, gogravity.ErrNoJob) {
				return
			}
			t.Fatal(err)
		}

		var data jobData
		if err := json.Unmarshal(job.Data, &data); err != nil {
			t.Fatal(err)
		}

		if !strings.HasPrefix(data.Message, "Job") {
			t.Fatal("Invalid read data")
		}
	})

	t.Run("Schedule", func(t *testing.T) {
		schedule := gogravity.Schedule{
			Cron:     "*/5 * * * * *",
			Timezone: "Europe/Rome",
			Active:   true,
			Once:     false,
			Delay:    0,
		}

		scheduleUuid, err := topic.AddSchedule(context.Background(), schedule)
		if err != nil {
			t.Fatal(err)
		}

		if err := topic.RemoveSchedule(context.Background(), scheduleUuid); err != nil {
			t.Fatal(err)
		}
	})
}
