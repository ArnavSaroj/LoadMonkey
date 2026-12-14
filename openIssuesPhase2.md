Set of features i need to add in phase 2 before wiring starting for phase 3

1.Ramp Up Testing For this needs to take a Target Load
2.Moving http client up to share connections and not use same ones :Done
3.Region Wise Request Mocking 
4.Changing http requests types to get , post ,put,update ,delete: Done
5.Heartbeat+Worker failure handling(More advanced Failure Handling Later like phi accrual )
6.Concurrent Tests by cordinator
7.Grafana dashboard for showing requests by cordinator
8.Golang UI 
9.Save info in inbuilt sqlite so that later we can refer it too

Cutoff Date : 1 Jan 2027


Advanced Features after these 
1.Final Report by cordinator :Combining Multiple Workers percentile sketches using hdrhistorogram or tdigest
2.Auto Breaking Point finder
3.Synchorinized State Barrier 
4.Traffic shapes like poisson, spike ,sawtooth
5.Run to run regression diff
6.Take a cordinator snapshot and save to disk prevents spof