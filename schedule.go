package gogravity

type Schedule struct {
	Cron     string
	Timezone string
	Active   bool
	Once     bool
	Delay    int32
}
