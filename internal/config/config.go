package config

import "time"

type Http_method int

const (
	get    Http_method = 0
	post   Http_method = 1
	delete Http_method = 2
	put    Http_method =3
)

//this is one which the cordinator sends to the worker
type Config struct {
	URL         string
	Http_method Http_method
	//duration in seconds
	Duration int
	// currently only taking static , will write enum for it later currenlty only takes 1 for static test as default
	Ramp_config int
	Timeout     int //in seconds
	Concurrency int //parallel requests sent by the worker
	//regarding body need to see how well it can go , i have not decided atp of writing code if we need to convert body to json or not

	Body     string
	TestId   uint32
	Interval time.Duration//interval time for results to come , an interval time of 2 seconds means metrics are sent every 2 seconds
}