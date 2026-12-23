// load is the client of hack/perf.py: raw requests over the standard library, so that little of
// what is measured is its own. It prints one JSON object of figures; its two modes:
//
//	api    writes, reads, lists and watches of an API server, and pods made, scheduled and run
//	       (on simulated nodes)
//	pods   on a node that runs containers: from a pod's creation to Running, one by one and
//	       many at once, then a Deployment left there
package main

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	server, token string
	hc            *http.Client
	out           = map[string]float64{}
)

func fail(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "load: "+format+"\n", a...)
	os.Exit(1)
}

func open(method, path, body string) (*http.Response, error) {
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	r, err := http.NewRequest(method, server+path, rd)
	if err != nil {
		return nil, err
	}
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Accept", "application/json")
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	return hc.Do(r)
}

// do sends a request and reads the answer whole: its status, its size.
func do(method, path, body string) (int, int64) {
	s, err := open(method, path, body)
	if err != nil {
		fail("%s %s: %v", method, path, err)
	}
	n, err := io.Copy(io.Discard, s.Body)
	s.Body.Close()
	if err != nil {
		fail("%s %s: %v", method, path, err)
	}
	return s.StatusCode, n
}

func must(method, path, body string) int64 {
	code, n := do(method, path, body)
	if code >= 300 {
		fail("%s %s: %d", method, path, code)
	}
	return n
}

func get(path string, into any) {
	s, err := open("GET", path, "")
	if err != nil {
		fail("GET %s: %v", path, err)
	}
	defer s.Body.Close()
	if err := json.NewDecoder(s.Body).Decode(into); err != nil {
		fail("GET %s: %v", path, err)
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// quantiles puts the median and the 99th percentile of t under name.
func quantiles(name string, t []time.Duration) {
	slices.Sort(t)
	out[name+"_p50_ms"] = ms(t[len(t)/2])
	out[name+"_p99_ms"] = ms(t[min(len(t)-1, len(t)*99/100)])
}

// many runs f(0..n) on c workers: how long each took, and all.
func many(n, c int, f func(i int)) ([]time.Duration, time.Duration) {
	took := make([]time.Duration, n)
	var next atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for range c {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				t := time.Now()
				f(i)
				took[i] = time.Since(t)
			}
		}()
	}
	wg.Wait()
	return took, time.Since(start)
}

type event struct {
	at   time.Time
	line []byte
}

// watch calls f with every event line of path from the version rv, until the server ends it.
func watch(path, rv string, ready *sync.WaitGroup, f func(event)) {
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	s, err := open("GET", path+sep+"watch=1&resourceVersion="+rv, "")
	if err != nil || s.StatusCode != 200 {
		fail("watch %s: %v", path, err)
	}
	ready.Done()
	rd := bufio.NewReaderSize(s.Body, 64<<10)
	for {
		l, err := rd.ReadBytes('\n')
		if err != nil {
			return
		}
		f(event{time.Now(), l})
	}
}

func version(path string) string {
	var l struct{ Metadata struct{ ResourceVersion string } }
	get(path+"?limit=1", &l)
	return l.Metadata.ResourceVersion
}

func name(line []byte) string {
	i := bytes.Index(line, []byte(`"name":"`))
	if i < 0 {
		return ""
	}
	rest := line[i+8:]
	return string(rest[:bytes.IndexByte(rest, '"')])
}

func namespace(ns string) {
	must("POST", "/api/v1/namespaces", `{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"`+ns+`"}}`)
	// Its service account, without which pods are refused by Kubernetes.
	for range 200 {
		if code, _ := do("GET", "/api/v1/namespaces/"+ns+"/serviceaccounts/default", ""); code == 200 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func api(pods, conc, watchers int) {
	namespace("w")
	cm := func(name string, i int) string {
		return fmt.Sprintf(`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"%s","labels":{"app":"load","part":"p%d"}},"data":{"value":"%d","text":"%s"}}`, name, i%10, i, strings.Repeat("x", 400))
	}
	const cms = "/api/v1/namespaces/w/configmaps"
	// Writes: one at a time, then many at once.
	t, _ := many(200, 1, func(i int) { must("POST", cms, cm(fmt.Sprintf("one-%d", i), i)) })
	quantiles("write_one", t)
	n := 12000
	t, all := many(n, conc, func(i int) { must("POST", cms, cm(fmt.Sprintf("many-%d", i), i)) })
	quantiles("write_many", t)
	out["writes_per_s"] = float64(n) / all.Seconds()
	// One object changed, many who watch: until the last of them has it.
	namespace("f")
	const fan = "/api/v1/namespaces/f/configmaps"
	must("POST", fan, cm("fan", 0))
	rv := version(fan)
	var up sync.WaitGroup
	var seen atomic.Int64
	last := make(chan time.Time, 1<<16)
	for range watchers {
		up.Add(1)
		go watch(fan, rv, &up, func(e event) {
			if seen.Add(1)%int64(watchers) == 0 {
				last <- e.at
			}
		})
	}
	up.Wait()
	time.Sleep(100 * time.Millisecond)
	t = nil
	for i := range 200 {
		at := time.Now()
		must("PUT", fan+"/fan", cm("fan", i))
		t = append(t, (<-last).Sub(at))
		time.Sleep(12 * time.Millisecond) // past the server's batching of events
	}
	quantiles("fanout", t)
	// And a burst of them: events given out a second.
	n = 2000
	at := time.Now()
	many(n, 16, func(i int) { must("POST", fan, cm(fmt.Sprintf("burst-%d", i), i)) })
	var end time.Time
	for range n {
		end = <-last
	}
	out["fanout_events_per_s"] = float64(n*watchers) / end.Sub(at).Seconds()

	// Pods, on the simulated nodes.
	namespace("p")
	const ps = "/api/v1/namespaces/p/pods"
	rv = version(ps)
	bound, running := make([]bool, pods), make([]bool, pods)
	var nb, nr atomic.Int64
	done := make(chan struct{})
	var tb, tr time.Time
	const shards = 4
	for s := range shards {
		up.Add(1)
		go watch(fmt.Sprintf("%s?labelSelector=shard%%3D%d", ps, s), rv, &up, func(e event) {
			var i int
			if _, err := fmt.Sscanf(name(e.line), "pod-%d", &i); err != nil || i >= pods {
				return
			}
			if !bound[i] && bytes.Contains(e.line, []byte(`"nodeName":"`)) {
				bound[i] = true
				if nb.Add(1) == int64(pods) {
					tb = e.at
				}
			}
			if !running[i] && bytes.Contains(e.line, []byte(`"phase":"Running"`)) {
				running[i] = true
				if nr.Add(1) == int64(pods) {
					tr = e.at
					close(done)
				}
			}
		})
	}
	up.Wait()
	at = time.Now()
	t, all = many(pods, conc, func(i int) {
		must("POST", ps, fmt.Sprintf(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"pod-%d","labels":{"app":"load","shard":"%d"}},"spec":{"nodeSelector":{"type":"kwok"},"tolerations":[{"key":"kwok.x-k8s.io/node","operator":"Exists"}],"containers":[{"name":"c","image":"registry.k8s.io/pause:3.10","resources":{"requests":{"cpu":"10m","memory":"16Mi"}}}]}}`, i, i%shards))
	})
	quantiles("pod_create", t)
	out["pods_created_s"] = all.Seconds()
	select {
	case <-done:
	case <-time.After(5 * time.Minute):
		fail("%d of %d pods bound, %d running after 5 minutes", nb.Load(), pods, nr.Load())
	}
	out["pods_scheduled_s"], out["pods_running_s"] = tb.Sub(at).Seconds(), tr.Sub(at).Seconds()
	time.Sleep(time.Second)
	// Reads, with these pods there.
	one := func(i int) { must("GET", fmt.Sprintf("%s/pod-%d", ps, i*7919%pods), "") }
	t, _ = many(4000, 1, one)
	quantiles("get", t)
	n = 40000
	_, all = many(n, conc, one)
	out["gets_per_s"] = float64(n) / all.Seconds()
	t, _ = many(200, 1, func(i int) { must("GET", ps+"?limit=500", "") })
	quantiles("list_500", t)
	t, _ = many(100, 1, func(i int) { must("GET", ps+"?labelSelector=shard%3D1&limit=100", "") })
	quantiles("list_label", t)
	t, _ = many(100, 1, func(i int) { must("GET", ps+"?fieldSelector=spec.nodeName%3Dsim-00007", "") })
	quantiles("list_node", t)
	t, _ = many(40, 1, func(i int) { must("GET", "/api/v1/pods", "") })
	quantiles("list_all", t)
}

func podSpec(image string) string {
	return `{"terminationGracePeriodSeconds":0,"containers":[{"name":"c","image":"` + image + `"}]}`
}

func pods(image string, one, burst, keep int) {
	const ps = "/api/v1/namespaces/default/pods"
	rv := version(ps)
	var up sync.WaitGroup
	up.Add(1)
	type state struct{ phase, name string }
	events := make(chan struct {
		state
		at time.Time
	}, 1<<16)
	go watch(ps, rv, &up, func(e event) {
		var v struct {
			Type   string
			Object struct {
				Metadata struct{ Name string }
				Status   struct{ Phase string }
			}
		}
		if json.Unmarshal(e.line, &v) != nil {
			return
		}
		if v.Type == "DELETED" {
			v.Object.Status.Phase = "gone"
		}
		events <- struct {
			state
			at time.Time
		}{state{v.Object.Status.Phase, v.Object.Metadata.Name}, e.at}
	})
	up.Wait()
	// until n pods whose names start with prefix are in this phase: when the last came to it.
	until := func(prefix, phase string, n int) time.Time {
		got := map[string]bool{}
		limit := time.After(2 * time.Minute)
		for {
			select {
			case e := <-events:
				if e.phase == phase && strings.HasPrefix(e.name, prefix) && !got[e.name] {
					if got[e.name] = true; len(got) == n {
						return e.at
					}
				}
			case <-limit:
				fail("%d of %d pods %s... %s after 2 minutes", len(got), n, prefix, phase)
			}
		}
	}
	mk := func(name string) string {
		return `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"` + name + `"},"spec":` + podSpec(image) + `}`
	}
	var start, stop []time.Duration
	for i := range one + 1 {
		n := fmt.Sprintf("one-%d", i)
		at := time.Now()
		must("POST", ps, mk(n))
		ran := until(n, "Running", 1).Sub(at)
		time.Sleep(50 * time.Millisecond)
		at = time.Now()
		must("DELETE", ps+"/"+n, "")
		gone := until(n, "gone", 1).Sub(at)
		if i > 0 { // the first one finds nothing cached
			start, stop = append(start, ran), append(stop, gone)
		}
		time.Sleep(100 * time.Millisecond)
	}
	quantiles("pod_start", start)
	quantiles("pod_stop", stop)
	var b []time.Duration
	for r := range 3 {
		at := time.Now()
		many(burst, burst, func(i int) { must("POST", ps, mk(fmt.Sprintf("burst%d-%d", r, i))) })
		b = append(b, until(fmt.Sprintf("burst%d-", r), "Running", burst).Sub(at))
		time.Sleep(200 * time.Millisecond)
		many(burst, burst, func(i int) { must("DELETE", fmt.Sprintf("%s/burst%d-%d", ps, r, i), "") })
		until(fmt.Sprintf("burst%d-", r), "gone", burst)
		time.Sleep(500 * time.Millisecond)
	}
	slices.Sort(b)
	out["pods_burst_ms"] = ms(b[1])
	if keep > 0 {
		at := time.Now()
		must("POST", "/apis/apps/v1/namespaces/default/deployments", fmt.Sprintf(`{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"idle"},"spec":{"replicas":%d,"selector":{"matchLabels":{"app":"idle"}},"template":{"metadata":{"labels":{"app":"idle"}},"spec":%s}}}`, keep, podSpec(image)))
		out["pods_deploy_ms"] = ms(until("idle-", "Running", keep).Sub(at))
	}
}

func main() {
	ca := flag.String("ca", "", "CA of the server's certificate")
	tokenFile := flag.String("token", "", "file of the bearer token")
	flag.StringVar(&server, "server", "", "URL of the API server")
	n := flag.Int("pods", 10000, "api: pods made on the simulated nodes")
	conc := flag.Int("concurrency", 64, "api: requests at once")
	watchers := flag.Int("watchers", 200, "api: watches of the changed object")
	image := flag.String("image", "registry.k8s.io/pause:3.10", "pods: their image")
	one := flag.Int("one", 20, "pods: started one by one")
	burst := flag.Int("burst", 20, "pods: started at once, three times")
	keep := flag.Int("keep", 60, "pods: of the Deployment left there")
	flag.Parse()
	pem, err := os.ReadFile(*ca)
	if err != nil {
		fail("%v", err)
	}
	t, err := os.ReadFile(*tokenFile)
	if err != nil {
		fail("%v", err)
	}
	token = strings.TrimSpace(string(t))
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(pem)
	hc = &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}, MaxIdleConnsPerHost: 1024, DisableCompression: true}}
	switch flag.Arg(0) {
	case "api":
		api(*n, *conc, *watchers)
	case "pods":
		pods(*image, *one, *burst, *keep)
	default:
		fail("api or pods")
	}
	b, _ := json.Marshal(out)
	fmt.Println(string(b))
}
