## GoGravity

An SDK for work with [Apio Gravity](https://gitlab.com/apio-private/apio-gravity) in Golang.

#### Install
```bash
go get github.com/ApioIoT/gogravity/v2
```

#### Connect
```golang
import "github.com/ApioIoT/gogravity/v2"

// Create client
client := gogravity.New(gogravity.Config{Uri: "your-gravity-uri"})

// Test connectivity
if err := client.Ping(context.Background()); err != nil {
  panic(err)
}

// Get topic resource
topic := client.Topic("your-topic")
```

#### AddJob
```golang
type Data struct {
  Message string `json:"message"`
}

data := Data{Message: "ciao"}

b, err := json.Marshal(data)
if err != nil {
  panic(err)
}

job, err := topic.AddJob(context.Background(), b)
if err != nil {
  panic(err)
}
```

#### FindJob
```golang
job, err := topic.FindJob(context.Background())
if err != nil {
  if errors.Is(err, gogravity.ErrNoJob) {
    return
  }
  panic(err)
}

var data yourType
if err := json.Unmarshal(job.Data, &data); err != nil {
  panic(err)
}
```

#### Complete
```golang
if err := client.CompleteJob(context.Background(), job); err != nil {
  panic(err)
} 
```

#### Fail
```golang
if err := client.FailJob(context.Background(), job); err != nil {
  panic(err)
}
```

#### Return
```golang
if err := client.ReturnJob(context.Background(), job); err != nil {
  panic(err)
} 
```

#### Schedule
```golang
schedule := gogravity.Schedule{
  Cron:     "*/5 * * * * *", 
  Timezon:  "Europe/Rome", 
  Active:   true, 
  Once:     false, 
  Delay:    0,
}

uuid, err := client.AddSchedule(context.Background(), schedule)
if err != nil {
  panic(err)
}

if err := topic.RemoveSchedule(context.Background(), uuid); err != nil {
  panic(err)
}
```
