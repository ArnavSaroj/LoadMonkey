package worker

type Ramp_config int 

const (
	Ramp_Undefined Ramp_config=iota
Static //keep it constant
Ramp//increase to target load over time fixed interval 
Stress //keep increasing to a higer level until things start breaking 
Spike //keep low and then suddenly jump to a higher level and hold


)


