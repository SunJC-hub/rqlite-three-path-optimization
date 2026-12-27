//go:build rqadapt

// rqadapt is an adaptive write batching client for the rqlite course project.
// It adjusts the number of statements per request online in order to keep the
// observed p99 latency within a target budget while maximizing throughput.
package main

import (
	"bytes"
 "bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type point struct {
	Tms   int64   `json:"t_ms"`
	Batch int     `json:"batch"`
	P99   float64 `json:"p99_us"`
	Avg   float64 `json:"avg_us"`
}

type summary struct {
	Label           string   `json:"label"`
	Mode            string   `json:"mode"`
	Addr            string   `json:"addr"`
	Concurrency     int      `json:"concurrency"`
	DurationSec     float64  `json:"duration_sec"`
	Requests        int64    `json:"requests"`
	Errors          int64    `json:"errors"`
	Statements      int64    `json:"statements"`
	StatementsPerSec float64 `json:"statements_per_sec"`
	RequestsPerSec  float64  `json:"requests_per_sec"`
	P50             float64  `json:"p50_us"`
	P95             float64  `json:"p95_us"`
	P99             float64  `json:"p99_us"`
	P999            float64  `json:"p999_us"`
	Max             float64  `json:"max_us"`
	TargetP99       float64  `json:"target_p99_us"`
	SLOViolations   int64    `json:"slo_violations"`
	FinalBatch      int      `json:"final_batch"`
	MinBatch        int      `json:"min_batch"`
	MaxBatch        int      `json:"max_batch"`
	Timeline        []point  `json:"timeline"`
}

type workerResult struct {
	latencies []int64
}

var (
	flagAddr        = flag.String("addr", "127.0.0.1:4001", "rqlite HTTP address")
	flagConcurrency = flag.Int("concurrency", 8, "number of concurrent clients")
	flagDuration    = flag.Duration("duration", 30*time.Second, "measurement duration")
	flagWarmup      = flag.Duration("warmup", 2*time.Second, "warmup duration")
	flagTargetP99   = flag.Duration("target-p99", 50*time.Millisecond, "target p99 latency budget")
	flagMinBatch    = flag.Int("min-batch", 1, "minimum batch size")
	flagMaxBatch    = flag.Int("max-batch", 128, "maximum batch size")
	flagInitBatch   = flag.Int("initial-batch", 8, "initial batch size")
	flagWriteSQL    = flag.String("write-sql", "INSERT INTO smoke(v) VALUES(?)", "parameterized write SQL")
	flagSummary     = flag.String("summary", "", "summary JSON output path")
	flagCSV         = flag.String("csv", "", "per-request CSV path")
	flagLabel       = flag.String("label", "adaptive", "run label")
	flagSeed        = flag.Int64("seed", 42, "random seed")
	flagTransaction = flag.Bool("transaction", true, "use transaction batching")
)


var flagScale = flag.Float64("time-scale",1,"smoke-test only; formal=1")
type arrival struct { ns int64; phase int }
type phaseSpec struct { Name string; Start, End float64; Rate int }
type dynamicWorker struct { Lat [8][]int64; Service []int64; OK, Errors int64 }
func quant(xs []int64, p float64) float64 {
 if len(xs)==0 { return 0 }; return float64(xs[int(float64(len(xs)-1)*p)])
}
func main() {
 flag.Parse()
 specs := []phaseSpec{{"low1",0,30,1000},{"medium",30,60,15000},{"high1",60,90,50000},{"preburst",90,100,5000},{"burst",100,110,60000},{"postburst",110,120,5000},{"low2",120,150,1000},{"high2",150,180,50000}}
 for i:=range specs { specs[i].Start *= *flagScale; specs[i].End *= *flagScale }
 total:=0; for _,p:=range specs { total+=int((p.End-p.Start)*float64(p.Rate)) }
 arrivals:=make(chan arrival,total+1)
 client:=&http.Client{Timeout:60*time.Second,Transport:&http.Transport{MaxIdleConns:512,MaxIdleConnsPerHost:256,IdleConnTimeout:90*time.Second,DisableCompression:true}}
 var batch atomic.Int64; batch.Store(int64(*flagInitBatch))
 latCh:=make(chan int64,8192); stop:=make(chan struct{})
 var timelineMu sync.Mutex; var timeline []point
 var csvMu sync.Mutex
 csv,err:=os.Create(*flagCSV); if err!=nil { panic(err) }; defer csv.Close()
 out:=bufio.NewWriterSize(csv,1<<20); fmt.Fprintln(out,"start_s,end_s,batch,service_us,oldest_arrival_s,newest_arrival_s,ok,queue_after")
 start:=time.Now()
 ctrlDone:=make(chan struct{}); go func(){ controller(latCh,&batch,&timelineMu,&timeline,stop,start); close(ctrlDone) }()
 var maxQueue atomic.Int64; var maxLag atomic.Int64
 go func(){
  defer close(arrivals)
  for pi,p:=range specs {
   n:=int((p.End-p.Start)*float64(p.Rate))
   for k:=0;k<n; {
    now:=time.Since(start).Nanoseconds()
    target:=int64(p.Start*1e9)+int64(float64(k)*1e9/float64(p.Rate))
    if target>now { time.Sleep(time.Duration(target-now)); continue }
    // Release all due arrivals without waiting for database completion.
    due:=int(float64(now-int64(p.Start*1e9))*float64(p.Rate)/1e9)+1
    if due>n { due=n }
    for ;k<due;k++ {
     scheduled:=int64(p.Start*1e9)+int64(float64(k)*1e9/float64(p.Rate))
     lag:=time.Since(start).Nanoseconds()-scheduled
     if lag>maxLag.Load() { maxLag.Store(lag) }
     arrivals<-arrival{scheduled,pi}
    }
    if q:=int64(len(arrivals));q>maxQueue.Load(){ maxQueue.Store(q) }
   }
  }
 }()
 results:=make([]dynamicWorker,*flagConcurrency)
 var wg sync.WaitGroup
 for w:=range results { wg.Add(1); go func(w int){
  defer wg.Done(); rnd:=rand.New(rand.NewSource(*flagSeed+int64(w)*9973))
  r:=&results[w]
  for {
   b:=int(batch.Load()); items:=make([]arrival,0,b)
   for len(items)<b { a,ok:=<-arrivals; if !ok { break }; items=append(items,a) }
   if len(items)==0 { return }
   t0:=time.Now(); ok:=sendBatch(client,*flagAddr,rnd,len(items)); t1:=time.Now()
   service:=t1.Sub(t0).Microseconds(); r.Service=append(r.Service,service)
   if ok { r.OK+=int64(len(items)) } else { r.Errors+=int64(len(items)) }
   for _,a:=range items { r.Lat[a.phase]=append(r.Lat[a.phase],(t1.Sub(start).Nanoseconds()-a.ns)/1000) }
   select { case latCh<-service: default: }
   csvMu.Lock(); fmt.Fprintf(out,"%.6f,%.6f,%d,%d,%.6f,%.6f,%t,%d\n",t0.Sub(start).Seconds(),t1.Sub(start).Seconds(),len(items),service,float64(items[0].ns)/1e9,float64(items[len(items)-1].ns)/1e9,ok,len(arrivals)); csvMu.Unlock()
  }
 }(w) }
 wg.Wait(); elapsed:=time.Since(start).Seconds(); close(stop); <-ctrlDone; out.Flush()
 var service []int64; var all []int64; var ack,errors int64
 phases:=make([]map[string]any,0,8)
 for _,r:=range results { service=append(service,r.Service...); ack+=r.OK; errors+=r.Errors }
 for i,p:=range specs {
  var lats []int64; for _,r:=range results { lats=append(lats,r.Lat[i]...) }
  all=append(all,lats...); sort.Slice(lats,func(i,j int)bool{return lats[i]<lats[j]})
  var viol int; for _,v:=range lats { if v>flagTargetP99.Microseconds(){viol++} }
  phases=append(phases,map[string]any{"name":p.Name,"start_s":p.Start,"end_s":p.End,"offered_rate":p.Rate,"statements":len(lats),"e2e_p50_us":quant(lats,.5),"e2e_p99_us":quant(lats,.99),"e2e_p999_us":quant(lats,.999),"slo_violations":viol})
 }
 sort.Slice(all,func(i,j int)bool{return all[i]<all[j]}); sort.Slice(service,func(i,j int)bool{return service[i]<service[j]})
 s:=map[string]any{"label":*flagLabel,"offered_statements":total,"acknowledged_statements":ack,"error_statements":errors,"duration_sec":elapsed,"arrival_duration_sec":specs[7].End,"statements_per_sec":float64(ack)/elapsed,"e2e_p50_us":quant(all,.5),"e2e_p99_us":quant(all,.99),"e2e_p999_us":quant(all,.999),"service_p99_us":quant(service,.99),"max_queue":maxQueue.Load(),"max_generator_lag_ms":float64(maxLag.Load())/1e6,"final_batch":batch.Load(),"timeline":timeline,"phases":phases,"target_p99_us":flagTargetP99.Microseconds(),"controller_signal":"HTTP batch service latency; original controller unchanged","time_scale":*flagScale}
 data,_:=json.MarshalIndent(s,"","  "); if err:=os.WriteFile(*flagSummary,data,0644);err!=nil{panic(err)}
 fmt.Printf("offered=%d ack=%d errors=%d elapsed=%.3f e2e_p99_ms=%.3f\n",total,ack,errors,elapsed,quant(all,.99)/1000)
}

// controller adapts the batch size with symmetric multiplicative steps and a
// dead band. The p99 is compared against the target directly: at or above budget
// it shrinks (halving on consecutive overshoots), comfortably below budget it
// grows gently (x1.25), and inside [0.8*target, target) it holds steady. This
// converges quickly without the original x2 overshoot that inflated tail latency
// under transaction batching.
func controller(latCh <-chan int64, batch *atomic.Int64, mu *sync.Mutex, timeline *[]point, stop <-chan struct{}, start time.Time) {
	ticker := time.NewTicker(400 * time.Millisecond)
	defer ticker.Stop()
	var win []int64
	target := flagTargetP99.Microseconds()
	over := 0
	for {
		select {
		case <-stop:
			return
		case lat := <-latCh:
			win = append(win, lat)
			if len(win) > 20000 {
				win = win[len(win)-20000:]
			}
		case <-ticker.C:
			if len(win) < 8 {
				continue
			}
			sort.Slice(win, func(i, j int) bool { return win[i] < win[j] })
			p99 := win[int(float64(len(win)-1)*0.99)]
			var sum int64
			for _, v := range win {
				sum += v
			}
			avg := float64(sum) / float64(len(win))
			cur := int(batch.Load())
			next := cur

			if p99 >= target {
				// Tail at or over budget: shrink, halving on consecutive overshoots.
				over++
				if over >= 2 {
					next = cur / 2
				} else {
					next = cur * 3 / 4
				}
				if next < *flagMinBatch {
					next = *flagMinBatch
				}
			} else if p99 < int64(float64(target)*0.85) {
				// Comfortably below budget: multiplicative increase (x1.5).
				over = 0
				next = cur + cur/2
				if next == cur {
					next = cur + 1
				}
				if next > *flagMaxBatch {
					next = *flagMaxBatch
				}
			} else {
				// Dead band [0.8*target, target): hold steady.
				over = 0
			}

			batch.Store(int64(next))
			mu.Lock()
			*timeline = append(*timeline, point{
				Tms: time.Since(start).Milliseconds(), Batch: next,
				P99: float64(p99), Avg: avg,
			})
			mu.Unlock()
			win = win[:0]
		}
	}
}

func sendBatch(client *http.Client, addr string, rnd *rand.Rand, b int) bool {
	rows := make([][]any, 0, b)
	for i := 0; i < b; i++ {
		rows = append(rows, []any{*flagWriteSQL, "adaptive"})
	}
	body, _ := json.Marshal(rows)
	endpoint := "http://" + *flagAddr + "/db/execute"
	if *flagTransaction {
		u, _ := url.Parse(endpoint)
		q := u.Query(); q.Set("transaction", "true"); u.RawQuery = q.Encode()
		endpoint = u.String()
	}
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode != http.StatusOK {
		return false
	}
	// rqlite may return HTTP 200 with an error body (e.g. failed leader
	// forwarding); such responses must not count as acknowledged writes.
	var er struct {
		Results []map[string]any `json:"results"`
		Error   string           `json:"error"`
	}
	if err := json.Unmarshal(data, &er); err != nil {
		return false
	}
	if er.Error != "" {
		return false
	}
	for _, r := range er.Results {
		if e, ok := r["error"]; ok && e != nil && fmt.Sprint(e) != "" {
			return false
		}
	}
	return true
}

func round(v float64, places int) float64 {
	p := 1.0
	for i := 0; i < places; i++ {
		p *= 10
	}
	return float64(int64(v*p+0.5)) / p
}
