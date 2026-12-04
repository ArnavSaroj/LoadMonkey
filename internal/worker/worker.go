package Worker

import (
	config "ArnavSaroj/LoadMonkey.git/internal/config"
	"ArnavSaroj/LoadMonkey.git/internal/metric"
	"io"
	"net/http"
	"sync"
	"time"

	"golang.org/x/tools/go/analysis/passes/defers"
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
	Id            uint32
	Mutex         sync.Mutex
	Worker_status worker_status
	RegionId     *Region
	Metrics       []*metric.Metrics
	Config        config.Config
}

type RequestResult struct{
	StatusCode int
	StartedAt time.Time
	EndedAt time.Time
	Error error
}


func NewWorker(id uint32, regionId *Region, config config.Config) *Worker {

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

func (w * Worker)RunWorker(){





}


//Fields response exposes
// type Response struct {
//     Status           string // e.g. "200 OK"
//     StatusCode       int    // e.g. 200
//     Proto            string // e.g. "HTTP/1.0"
//     ProtoMajor       int    // e.g. 1
//     ProtoMinor       int    // e.g. 0
//     Header           Header
//     Body             io.ReadCloser
//     ContentLength    int64
//     TransferEncoding []string
//     Close            bool
//     Uncompressed     bool
//     Trailer          Header
//     Request          *Request
//     TLS              *tls.ConnectionState
// }


//request for get func, returns status code only for now
func(w *Worker)sendGetRequest()(*RequestResult,error){

	startTime:=time.Now()
resp,err:=http.Get(w.Config.URL)

if err!=nil{
	return nil,err
}



defer resp.Body.Close()

_,err=io.ReadAll(resp.Body)

if err!=nil{
	return nil,err
}

endTime:=time.Now()

//read status code to decide to add where in metrics,all of these should be returned at end and should be collected for the metrics
statusCode:=resp.StatusCode

//TODO add to metrics for status code and eventually other details 

return &RequestResult{
	StatusCode: statusCode,
	StartedAt: startTime,
	EndedAt: endTime,
	Error:err,
},nil


}


