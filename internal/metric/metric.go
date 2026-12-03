package metric

type Metrics struct{
	interval_id uint32
	p99 float64
	p90 float64
	p95 float64
	latency float64
	failed_requests int
	total_requests int

}
//starting initialise too 0
func New_metric()(*Metrics){

return &Metrics{};

}

