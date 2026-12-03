package Worker

import (
	config "ArnavSaroj/LoadMonkey.git/internal/config"
	"ArnavSaroj/LoadMonkey.git/internal/metric"
	"sync"
)

//custom enum type to define worker_status and later for region too
//golang doesn't hv enum

type worker_status int

type Region int 

const (
	//more regions to be added later only india and usa europr for now
	IND Region =1
	USA Region =2
	EUROPE Region =3
)

const (
	idle    worker_status = 0
	working worker_status = 1
	failed  worker_status = 2
)

type Worker struct {
	Id            int
	Mutex         sync.Mutex
	Worker_status worker_status
	RegionId     *Region
	Metrics       []*metric.Metrics
	Config        config.Config
}

func NewWorker(id int, regionId *Region, config config.Config) *Worker {

	return &Worker{
		Id:            id,
		Mutex:         sync.Mutex{},
		RegionId:     regionId,
		Worker_status: 0,
		Metrics: []*metric.Metrics{
			metric.New_metric(),
		},
		Config: config,
	}

}




