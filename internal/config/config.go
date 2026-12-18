package config

import "time"

type Http_method int

type Ramp_config int

const (
	Ramp_Undefined Ramp_config = iota
	Static                     //keep it constant
	Ramp                       //increase to target load over time fixed interval
	Stress                     //keep increasing to a higer level until things start breaking
	Spike                      //keep low and then suddenly jump to a higher level and hold

)

const (
	unspecified Http_method = 0
	get         Http_method = 1
	post        Http_method = 2
	delete      Http_method = 3
	put         Http_method = 4
)

type Region int

const (
	//more regions to be added later only india and usa europr for now
	REGION_UNSPECIFIED Region = iota
	IND
	USA
	EUROPE
)

//this is one which the cordinator sends to the worker
type Config struct {
	URL         string
	Http_method Http_method
	//duration in seconds
	Duration int
	// currently only taking static , will write enum for it later currenlty only takes 1 for static test as default
	Ramp_config Ramp_config
	Timeout     int //in seconds
	Concurrency int //parallel requests sent by the worker
	//regarding body need to see how well it can go , i have not decided atp of writing code if we need to convert body to json or not

	Body     string
	TestId   uint32
	Interval time.Duration //interval time for results to come , an interval time of 2 seconds means metrics are sent every 2 seconds
	TargetRps *uint32
	MockLatency bool //if true region mocking is there otherwise nope 
	HomeRegion Region //home region for request mocking
}

func (c *Config) NewConfig(url string, Http_method Http_method, duration int, RampConfig Ramp_config, Timeout int, concurrency int, body string, testId uint32, interval time.Duration,targetRps *uint32,mockLatency bool,homeRegion int ) *Config {
	return &Config{
		URL:         url,
		Http_method: Http_method,
		Duration:    duration,
		Ramp_config: RampConfig,
		Timeout:     Timeout,
		Concurrency: concurrency,
		Body:        body,
		TestId:      testId,
		Interval:    interval,
		TargetRps: targetRps,
		MockLatency:true ,
		HomeRegion: 1,
	}
}

func (c *Config) ConvertHttpMethod() string {
	switch c.Http_method {
	case get:
		return "GET"

	case post:
		return "POST"
	case delete:
		return "DELETE"
	case put:
		return "PUT"
	default:
		return ""

	}
}
