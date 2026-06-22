## GoGravity

An SDK for work with [Apio Gravity](https://gitlab.com/apio-private/apio-gravity) in Golang.

#### Install
```bash
go get github.com/ApioIoT/gogravity
```

#### Connect
```golang
client, err := gogravity.New(gogravity.Config{
  GravityUri: "http://localhost:7000",
  Timezone: "Europe/Rome",
})
if err != nil {
  panic(err)
}
defer client.Close()

// Test connection
if err := client.Ping(context.Background()); err != nil {
  panic(err)
}
```

#### Topic
```golang
topic, err := client.Topic(context.Background(), "project.resource.action")
if err != nil {
  panic(err)
}
```

#### Enqueue
```golang
type Payload struct {
  Message string `json:"message"`
}

job, err := topic.Enqueue(context.Background(), Payload{ Message: "ciao" })
if err != nil {
  panic(err)
}
```

#### Try Dequeue
```golang
job, err := topic.TryDequeue(context.Background())
if err != nil && !errors.Is(err, gogravity.ErrNoJob) {
  panic(err)
}
```

#### Listen
```golang
jobs, unsub, err := topic.Listen("* * * * * *")
if err != nil {
  panic(err)
}
defer unsub()

for job := range jobs {
  // ...
}
```

#### Complete
```golang
if err := client.Complete(context.Background(), job); err != nil {
  panic(err)
} 
```

#### Fail
```golang
if err := client.Fail(context.Background(), job); err != nil {
  panic(err)
}
```

#### Return
```golang
if err := client.Return(context.Background(), job); err != nil {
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
