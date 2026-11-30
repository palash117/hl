// Command loadgen drives the prototype server through the full user journey
// (join queue -> poll -> hold -> pay -> poll order) with N concurrent virtual
// users, then prints latency percentiles and checks the correctness
// invariants via /admin/stats. It is the runnable twin of loadtest/spike.js.
//
//	go run ./cmd/server &
//	go run ./cmd/loadgen -users 60000 -concurrency 3000
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"
)

var (
	base     = flag.String("url", "http://127.0.0.1:8080", "server base URL")
	users    = flag.Int("users", 60000, "virtual users (seats in default venue: 50,000)")
	conc     = flag.Int("concurrency", 3000, "concurrent virtual users")
	payRate  = flag.Float64("pay-rate", 0.6, "fraction of holders who pay")
	deadline = flag.Duration("deadline", 3*time.Minute, "give up on a user after this long")
)

type rec struct {
	mu   sync.Mutex
	lats map[string][]time.Duration
	outc map[string]int
}

func (r *rec) lat(name string, d time.Duration) {
	r.mu.Lock()
	r.lats[name] = append(r.lats[name], d)
	r.mu.Unlock()
}

func (r *rec) out(name string) {
	r.mu.Lock()
	r.outc[name]++
	r.mu.Unlock()
}

var client *http.Client

func main() {
	flag.Parse()
	client = &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{MaxIdleConns: *conc, MaxIdleConnsPerHost: *conc, IdleConnTimeout: time.Minute},
	}
	r := &rec{lats: map[string][]time.Duration{}, outc: map[string]int{}}
	ids := make(chan int)
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < *conc; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range ids {
				journey(r, id)
			}
		}()
	}
	for i := 1; i <= *users; i++ {
		ids <- i
	}
	close(ids)
	wg.Wait()
	elapsed := time.Since(start)

	// Let the async pipeline drain before judging correctness.
	var st map[string]any
	for i := 0; i < 60; i++ {
		st = stats()
		lg, _ := st["log"].(map[string]any)
		orders, _ := st["orders"].(map[string]any)
		if lg["lag"] == 0.0 && orders["PAYMENT_PENDING"] == nil {
			break
		}
		time.Sleep(time.Second)
	}

	fmt.Printf("\n== %d users, concurrency %d, %.1fs ==\n", *users, *conc, elapsed.Seconds())
	fmt.Println("outcomes:")
	keys := make([]string, 0, len(r.outc))
	for k := range r.outc {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("  %-22s %d\n", k, r.outc[k])
	}
	fmt.Println("latency (server round trip):")
	for _, name := range []string{"join", "hold", "pay", "hold_to_paid"} {
		l := r.lats[name]
		if len(l) == 0 {
			continue
		}
		sort.Slice(l, func(i, j int) bool { return l[i] < l[j] })
		p := func(q float64) time.Duration { return l[min(len(l)-1, int(q*float64(len(l))))] }
		fmt.Printf("  %-13s n=%-6d p50=%-9v p90=%-9v p99=%-9v max=%v\n", name, len(l),
			p(.50).Round(time.Microsecond), p(.90).Round(time.Microsecond), p(.99).Round(time.Microsecond), l[len(l)-1].Round(time.Microsecond))
	}
	seats, _ := st["seats"].(map[string]any)
	ok := st["recon_clean"] == true && st["seat_invariants"] == "ok" && seats["Sold"] == st["paid_seats_db"]
	if psp, _ := st["psp"].(map[string]any); psp != nil {
		orders, _ := st["orders"].(map[string]any)
		ok = ok && psp["live_charges"] == orders["PAID"]
	}
	if !ok {
		// Only on failure: the server's full view, to diagnose it.
		pretty, _ := json.MarshalIndent(st, "", "  ")
		fmt.Printf("server /admin/stats:\n%s\n", pretty)
		fmt.Println("CORRECTNESS CHECK FAILED")
		os.Exit(1)
	}
	fmt.Println("correctness: no double-sold seat, sold seats == paid seats, live charges == paid orders")
}

func journey(r *rec, id int) {
	end := time.Now().Add(*deadline)
	user, dev := fmt.Sprintf("lg-%d", id), fmt.Sprintf("dev-%d", id)

	t := time.Now()
	code, _, _ := call("POST", "/v1/queue/join", "", dev, map[string]string{"user": user, "device": dev})
	r.lat("join", time.Since(t))
	if code != 200 {
		r.out(fmt.Sprintf("join_%d", code))
		return
	}

	var token string
	for n := 0; token == ""; n++ {
		if time.Now().After(end) {
			r.out("gave_up_in_queue")
			return
		}
		code, body, _ := call("GET", "/v1/queue/status?user="+user, "", dev, nil)
		if code == 200 {
			token, _ = body["token"].(string)
		}
		if token == "" {
			sleepJitter(n, 200*time.Millisecond, 2*time.Second)
		}
	}

	tier := []string{"A", "A", "A", "A", "B", "B", "C", "D"}[rand.IntN(8)]
	qty := 1 + rand.IntN(4)
	var orderID string
	for n := 0; ; n++ {
		t = time.Now()
		code, body, retry := call("POST", "/v1/holds", token, dev, map[string]any{"tier": tier, "qty": qty})
		r.lat("hold", time.Since(t))
		if code == 201 {
			orderID, _ = body["order_id"].(string)
			r.out("hold_ok")
			break
		}
		if code == 409 { // sold out in that tier: try any other tier once
			if e, _ := body["error"].(string); e == "sold_out" && n == 0 {
				tier = []string{"A", "B", "C", "D"}[rand.IntN(4)]
				continue
			}
			r.out("hold_409_" + fmt.Sprint(body["error"]))
			return
		}
		if (code == 429 || code == 503) && n < 4 {
			r.out(fmt.Sprintf("hold_retry_%d", code))
			if retry > 0 {
				time.Sleep(retry + time.Duration(rand.Int64N(int64(retry))))
			} else {
				sleepJitter(n, 100*time.Millisecond, 2*time.Second)
			}
			continue
		}
		r.out(fmt.Sprintf("hold_fail_%d", code))
		return
	}

	if rand.Float64() >= *payRate {
		r.out("abandoned_hold")
		return
	}
	paid := time.Now()
	for n := 0; ; n++ {
		t = time.Now()
		code, _, _ := call("POST", "/v1/orders/"+orderID+"/pay", token, dev, map[string]string{"card_token": "tok_test_visa"})
		r.lat("pay", time.Since(t))
		if code == 202 {
			break
		}
		if (code == 429 || code == 503) && n < 6 {
			sleepJitter(n, 200*time.Millisecond, 2*time.Second)
			continue
		}
		r.out(fmt.Sprintf("pay_fail_%d", code))
		return
	}
	for n := 0; time.Now().Before(end); n++ {
		sleepJitter(min(n, 3), 250*time.Millisecond, 2*time.Second)
		code, body, _ := call("GET", "/v1/orders/"+orderID, token, dev, nil)
		if code != 200 {
			continue
		}
		switch s, _ := body["status"].(string); s {
		case "PAID":
			r.lat("hold_to_paid", time.Since(paid))
			r.out("paid")
			return
		case "FAILED", "CANCELLED", "REFUNDED", "EXPIRED":
			r.out("order_" + s)
			return
		}
	}
	r.out("gave_up_waiting_for_confirmation")
}

// sleepJitter is full-jitter exponential backoff.
func sleepJitter(n int, base, max time.Duration) {
	ceil := base << min(n, 20)
	if ceil > max {
		ceil = max
	}
	time.Sleep(time.Duration(rand.Int64N(int64(ceil))))
}

func call(method, path, token, dev string, body any) (int, map[string]any, time.Duration) {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, *base+path, rd)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Device-Id", dev)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, 0
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	var retry time.Duration
	if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil {
		retry = time.Duration(s) * time.Second
	}
	return resp.StatusCode, out, retry
}

func stats() map[string]any {
	_, st, _ := call("GET", "/admin/stats", "", "", nil)
	return st
}
