// bench creates many pods through client-go, the official Kubernetes client,
// and measures how fast an API server takes them, schedules them and sees
// them Running: the "million pods" test of k8s-1m, at the scale a machine
// allows. It runs unchanged against kind and kib.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type result struct {
	Server          string  `json:"server"`
	Pods            int     `json:"pods"`
	Concurrency     int     `json:"concurrency"`
	CreateSeconds   float64 `json:"create_seconds"`
	CreatePerSecond float64 `json:"create_per_second"`
	ScheduledSecs   float64 `json:"all_scheduled_seconds"`
	RunningSecs     float64 `json:"all_running_seconds"`
	Scheduled       int64   `json:"scheduled"`
	Running         int64   `json:"running"`
	Errors          int64   `json:"errors"`
	FirstError      string  `json:"first_error,omitempty"`
	DeleteSeconds   float64 `json:"delete_seconds,omitempty"`
	TimedOut        bool    `json:"timed_out"`
}

func main() {
	kubeconfig := flag.String("kubeconfig", os.Getenv("KUBECONFIG"), "kubeconfig")
	n := flag.Int("pods", 1000, "pods to create")
	conc := flag.Int("concurrency", 64, "parallel creates")
	ns := flag.String("namespace", "bench", "namespace (made fresh)")
	selector := flag.String("node-selector", "", "nodeSelector k=v for the pods")
	tolerate := flag.String("tolerate", "", "a NoSchedule taint key=value the pods tolerate")
	image := flag.String("image", "registry.k8s.io/pause:3.10", "container image")
	timeout := flag.Duration("timeout", 2*time.Hour, "give up after")
	cleanup := flag.Bool("cleanup", true, "delete the namespace at the end")
	watchers := flag.Int("watchers", 8, "parallel watches, one per shard label, that see the pods")
	cpuprofile := flag.String("cpuprofile", "", "write a CPU profile of the client here")
	flag.Parse()
	if *cpuprofile != "" {
		f, err := os.Create(*cpuprofile)
		if err != nil {
			panic(err)
		}
		_ = pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}

	cfg, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		panic(err)
	}
	cfg.QPS, cfg.Burst = 1e6, 1e6
	cfg.Timeout = 60 * time.Second
	// Over HTTP/1.1 (kib) client-go keeps only 25 idle connections, so with more
	// workers than that it opens a new one for most requests. Keep one per worker;
	// over HTTP/2 (kube-apiserver) this changes nothing.
	// Our own transport, with client-go's TLS settings: client-go keeps only 25 idle
	// connections per host and wraps its transport so that it cannot be changed, which over
	// HTTP/1.1 means a new TLS connection for most requests once there are more workers.
	// HTTP/2 is used when the server offers it (kube-apiserver), one connection per worker otherwise.
	tlsCfg, err := rest.TLSConfigFor(cfg)
	if err != nil {
		panic(err)
	}
	cfg.Transport = &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		TLSClientConfig:     tlsCfg,
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        0,
		MaxIdleConnsPerHost: *conc + 16,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
		DialContext:         (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	}
	cfg.TLSClientConfig = rest.TLSClientConfig{}
	cs := kubernetes.NewForConfigOrDie(cfg)
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	res := result{Server: cfg.Host, Pods: *n, Concurrency: *conc}

	// A fresh namespace.
	_ = cs.CoreV1().Namespaces().Delete(ctx, *ns, metav1.DeleteOptions{})
	for {
		_, err := cs.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: *ns}}, metav1.CreateOptions{})
		if err == nil {
			break
		}
		if !apierrors.IsAlreadyExists(err) && !apierrors.IsConflict(err) && !strings.Contains(err.Error(), "terminated") {
			panic(err)
		}
		time.Sleep(time.Second)
	}

	var scheduled, running int64
	state := make([]uint8, *n) // bit 1: scheduled, bit 2: running
	var mu sync.Mutex
	start := time.Now()
	var schedAt, runAt atomic.Value
	index := func(name string) int {
		var i int
		if _, err := fmt.Sscanf(name, "bench-%d", &i); err != nil || i < 0 || i >= *n {
			return -1
		}
		return i
	}
	see := func(p *corev1.Pod) {
		i := index(p.Name)
		if i < 0 {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if p.Spec.NodeName != "" && state[i]&1 == 0 {
			state[i] |= 1
			if atomic.AddInt64(&scheduled, 1) == int64(*n) {
				schedAt.Store(time.Since(start))
			}
		}
		if p.Status.Phase == corev1.PodRunning && state[i]&2 == 0 {
			state[i] |= 2
			if atomic.AddInt64(&running, 1) == int64(*n) {
				runAt.Store(time.Since(start))
			}
		}
	}
	// Watch from the namespace's start; on expiry list again (in pages) and carry on.
	// One watch per shard label, so decoding the events is not what is measured.
	for shard := 0; shard < *watchers; shard++ {
		sel := fmt.Sprintf("shard=%d", shard)
		go func() {
			rv := ""
			for ctx.Err() == nil {
				if rv == "" {
					opts := metav1.ListOptions{Limit: 5000, LabelSelector: sel}
					for {
						l, err := cs.CoreV1().Pods(*ns).List(ctx, opts)
						if err != nil {
							time.Sleep(time.Second)
							break
						}
						for i := range l.Items {
							see(&l.Items[i])
						}
						rv = l.ResourceVersion
						if l.Continue == "" {
							break
						}
						opts.Continue = l.Continue
					}
					if rv == "" {
						continue
					}
				}
				w, err := cs.CoreV1().Pods(*ns).Watch(ctx, metav1.ListOptions{ResourceVersion: rv, AllowWatchBookmarks: true, LabelSelector: sel})
				if err != nil {
					rv = ""
					time.Sleep(time.Second)
					continue
				}
				for ev := range w.ResultChan() {
					if ev.Type == watch.Error {
						rv = ""
						break
					}
					if p, ok := ev.Object.(*corev1.Pod); ok {
						rv = p.ResourceVersion
						if ev.Type != watch.Deleted {
							see(p)
						}
					}
				}
				w.Stop()
			}
		}()
	}

	pod := func(i int) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("bench-%07d", i), Labels: map[string]string{"app": "bench", "shard": strconv.Itoa(i % *watchers)}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: *image}}},
		}
		if k, v, ok := strings.Cut(*selector, "="); ok {
			p.Spec.NodeSelector = map[string]string{k: v}
		}
		if k, v, ok := strings.Cut(*tolerate, "="); ok {
			p.Spec.Tolerations = []corev1.Toleration{{Key: k, Operator: corev1.TolerationOpEqual, Value: v, Effect: corev1.TaintEffectNoSchedule}}
		}
		return p
	}
	var next, errs, created int64
	var firstErr atomic.Value
	var wg sync.WaitGroup
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				i := int(atomic.AddInt64(&next, 1) - 1)
				if i >= *n {
					return
				}
				for try := 0; ; try++ {
					_, err := cs.CoreV1().Pods(*ns).Create(ctx, pod(i), metav1.CreateOptions{})
					if err == nil || apierrors.IsAlreadyExists(err) {
						atomic.AddInt64(&created, 1)
						break
					}
					atomic.AddInt64(&errs, 1)
					firstErr.CompareAndSwap(nil, err.Error())
					if try > 20 || ctx.Err() != nil {
						break
					}
					time.Sleep(time.Duration(100*(try+1)) * time.Millisecond)
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				fmt.Fprintf(os.Stderr, "%6.0fs created %d scheduled %d running %d errors %d\n", time.Since(start).Seconds(),
					atomic.LoadInt64(&created), atomic.LoadInt64(&scheduled), atomic.LoadInt64(&running), atomic.LoadInt64(&errs))
			}
		}
	}()
	wg.Wait()
	res.CreateSeconds = time.Since(start).Seconds()
	res.CreatePerSecond = float64(created) / res.CreateSeconds
	for ctx.Err() == nil && atomic.LoadInt64(&running) < int64(*n) {
		time.Sleep(100 * time.Millisecond)
	}
	close(done)
	res.TimedOut = ctx.Err() != nil
	res.Scheduled, res.Running, res.Errors = atomic.LoadInt64(&scheduled), atomic.LoadInt64(&running), atomic.LoadInt64(&errs)
	if v, ok := schedAt.Load().(time.Duration); ok {
		res.ScheduledSecs = v.Seconds()
	}
	if v, ok := runAt.Load().(time.Duration); ok {
		res.RunningSecs = v.Seconds()
	}
	if v, ok := firstErr.Load().(string); ok {
		res.FirstError = v
	}
	if *cleanup {
		t := time.Now()
		dctx, dcancel := context.WithTimeout(context.Background(), 30*time.Minute)
		defer dcancel()
		_ = cs.CoreV1().Pods(*ns).DeleteCollection(dctx, metav1.DeleteOptions{}, metav1.ListOptions{})
		_ = cs.CoreV1().Namespaces().Delete(dctx, *ns, metav1.DeleteOptions{})
		for dctx.Err() == nil {
			if _, err := cs.CoreV1().Namespaces().Get(dctx, *ns, metav1.GetOptions{}); apierrors.IsNotFound(err) {
				break
			}
			time.Sleep(500 * time.Millisecond)
		}
		res.DeleteSeconds = time.Since(t).Seconds()
	}
	out, _ := json.Marshal(res)
	fmt.Println(string(out))
}
