package metric

type Metrics struct{
	Interval_id uint32
	P99 int32
	P90 int32
	P95 int32
	Latency int32 //mean latency
	FailedRequests int
	TotalRequests int

}

func New_metric()(*Metrics){

return &Metrics{};

}

