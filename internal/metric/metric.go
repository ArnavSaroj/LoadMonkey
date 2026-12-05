package metric

type Metrics struct{
	Interval_id uint32
	P99 float64
	P90 float64
	P95 float64
	Latency float64 //P50 latency
	FailedRequests int
	TotalRequests int

}
//starting initialise too 0
func New_metric()(*Metrics){

return &Metrics{};

}

