// loadgen — нагрузочный тест SIS 4 (open-loop, постоянная частота запросов по ступеням).
//
// Open-loop: запросы отправляются по расписанию независимо от того, ответил ли сервер, а
// задержка считается от *запланированного* момента отправки — так очередь на стороне
// клиента/сервера видна в latency (нет coordinated omission, как у closed-loop теста из SIS 2).
//
//	loadgen -target dns:///notification-api-headless:50051 -lb round_robin \
//	        -stages 60s:500,60s:1000,60s:2000 -send-ratio 0.4
//
// Вывод: строка CSV в секунду (для графиков) и сводка по каждой ступени.
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "notification-service/pb"
)

type stage struct {
	dur  time.Duration
	rate int
}

func parseStages(s string) ([]stage, error) {
	var out []stage
	for _, part := range strings.Split(s, ",") {
		d, r, ok := strings.Cut(strings.TrimSpace(part), ":")
		if !ok {
			return nil, fmt.Errorf("bad stage %q (want 60s:1000)", part)
		}
		dur, err := time.ParseDuration(d)
		if err != nil {
			return nil, err
		}
		rate, err := strconv.Atoi(r)
		if err != nil {
			return nil, err
		}
		out = append(out, stage{dur, rate})
	}
	return out, nil
}

// window — статистика за одну секунду (или за ступень).
type window struct {
	mu        sync.Mutex
	send, get []time.Duration // только успешные
	codes     map[codes.Code]int
	dropped   int
}

func newWindow() *window { return &window{codes: map[codes.Code]int{}} }

func (w *window) add(isSend bool, d time.Duration, c codes.Code) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.codes[c]++
	if c == codes.OK || c == codes.NotFound {
		if isSend {
			w.send = append(w.send, d)
		} else {
			w.get = append(w.get, d)
		}
	}
}

func pct(xs []time.Duration, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
	i := int(float64(len(xs)-1) * p)
	return float64(xs[i].Microseconds()) / 1000
}

func (w *window) total() int {
	n := 0
	for _, v := range w.codes {
		n += v
	}
	return n
}

// ids — кольцевой буфер последних созданных notification_id для GetStatus.
type ids struct {
	mu  sync.Mutex
	buf []string
	n   int
}

func (r *ids) put(id string) {
	r.mu.Lock()
	r.buf[r.n%len(r.buf)] = id
	r.n++
	r.mu.Unlock()
}

func (r *ids) pick() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.n == 0 {
		return ""
	}
	m := min(r.n, len(r.buf))
	return r.buf[rand.IntN(m)]
}

func main() {
	target := flag.String("target", "localhost:50051", "gRPC target, e.g. dns:///svc-headless:50051")
	lb := flag.String("lb", "pick_first", "pick_first | round_robin (client-side LB over DNS records)")
	conns := flag.Int("conns", 4, "number of ClientConns (each is one HTTP/2 connection with pick_first)")
	stagesF := flag.String("stages", "30s:500", "comma-separated dur:rps steps")
	sendRatio := flag.Float64("send-ratio", 0.4, "share of SendNotification; the rest is GetStatus")
	dupRatio := flag.Float64("dup-ratio", 0.02, "share of sends that reuse an idempotency key")
	timeout := flag.Duration("timeout", 2*time.Second, "per-request deadline")
	maxInflight := flag.Int("max-inflight", 20000, "client-side cap; above it requests are counted as dropped")
	users := flag.Int("users", 200000, "user id range")
	flag.Parse()

	stages, err := parseStages(*stagesF)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	cfg := fmt.Sprintf(`{"loadBalancingConfig":[{"%s":{}}]}`, *lb)
	clients := make([]pb.NotificationServiceClient, *conns)
	for i := range clients {
		cc, err := grpc.NewClient(*target,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultServiceConfig(cfg))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer cc.Close()
		clients[i] = pb.NewNotificationServiceClient(cc)
	}

	recent := &ids{buf: make([]string, 50000)}
	keys := &ids{buf: make([]string, 10000)}
	var inflight atomic.Int64
	var seq atomic.Int64
	runID := strconv.FormatInt(time.Now().UnixNano(), 36)

	var curMu sync.Mutex
	cur := newWindow()
	stageWin := newWindow()

	fire := func(planned time.Time) {
		if inflight.Load() >= int64(*maxInflight) {
			curMu.Lock()
			cur.dropped++
			stageWin.dropped++
			curMu.Unlock()
			return
		}
		inflight.Add(1)
		go func() {
			defer inflight.Add(-1)
			cl := clients[rand.IntN(len(clients))]
			ctx, cancel := context.WithDeadline(context.Background(), planned.Add(*timeout))
			defer cancel()
			isSend := rand.Float64() < *sendRatio
			id := recent.pick()
			if id == "" {
				isSend = true
			}
			var err error
			if isSend {
				key := runID + "-" + strconv.FormatInt(seq.Add(1), 10)
				if rand.Float64() < *dupRatio {
					if k := keys.pick(); k != "" {
						key = k
					}
				}
				var resp *pb.SendResponse
				resp, err = cl.SendNotification(ctx, &pb.SendRequest{
					IdempotencyKey: key,
					UserId:         strconv.Itoa(1 + rand.IntN(*users)),
					TemplateId:     "order_shipped",
					Channel:        [...]string{"push", "email", "sms", "in-app"}[rand.IntN(4)],
					Payload:        `{"order":"42","eta":"tomorrow"}`,
				})
				if err == nil {
					recent.put(resp.GetNotificationId())
					keys.put(key)
				}
			} else {
				_, err = cl.GetStatus(ctx, &pb.StatusRequest{NotificationId: id})
			}
			d := time.Since(planned)
			c := status.Code(err)
			curMu.Lock()
			w, sw := cur, stageWin
			curMu.Unlock()
			w.add(isSend, d, c)
			sw.add(isSend, d, c)
		}()
	}

	fmt.Println("t,target_rps,done,ok,unavailable,exhausted,deadline,other,dropped,inflight,send_p50,send_p95,send_p99,get_p50,get_p95,get_p99")
	var summaries []string
	start := time.Now()
	t := 0
	for _, st := range stages {
		curMu.Lock()
		stageWin = newWindow()
		curMu.Unlock()
		stageStart := time.Now()
		interval := time.Second / time.Duration(st.rate)
		next := stageStart
		sec := time.NewTicker(time.Second)
		end := stageStart.Add(st.dur)
		tick := time.NewTicker(time.Millisecond)
	loop:
		for {
			select {
			case now := <-tick.C:
				for !next.After(now) && next.Before(end) {
					fire(next)
					next = next.Add(interval)
				}
				if !now.Before(end) {
					break loop
				}
			case <-sec.C:
				t++
				curMu.Lock()
				w := cur
				cur = newWindow()
				curMu.Unlock()
				printLine(t, st.rate, w, inflight.Load())
			}
		}
		tick.Stop()
		sec.Stop()
		time.Sleep(*timeout) // дождаться хвоста ступени
		curMu.Lock()
		sw := stageWin
		curMu.Unlock()
		summaries = append(summaries, summary(st, sw))
	}
	fmt.Printf("\n# total %.0fs\n# stage_rps,sent,ok%%,unavailable,exhausted,deadline,other,dropped,achieved_ok_rps,send_p50,send_p95,send_p99,get_p50,get_p95,get_p99\n", time.Since(start).Seconds())
	for _, s := range summaries {
		fmt.Println("# " + s)
	}
}

func split(w *window) (ok, unav, exh, dl, other int) {
	for c, n := range w.codes {
		switch c {
		case codes.OK, codes.NotFound:
			ok += n
		case codes.Unavailable:
			unav += n
		case codes.ResourceExhausted:
			exh += n
		case codes.DeadlineExceeded:
			dl += n
		default:
			other += n
		}
	}
	return
}

func printLine(t, rate int, w *window, inflight int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	ok, unav, exh, dl, other := split(w)
	fmt.Printf("%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%.1f,%.1f,%.1f,%.1f,%.1f,%.1f\n", t, rate, w.total(), ok, unav, exh, dl, other,
		w.dropped, inflight, pct(w.send, .5), pct(w.send, .95), pct(w.send, .99), pct(w.get, .5), pct(w.get, .95), pct(w.get, .99))
}

func summary(st stage, w *window) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	ok, unav, exh, dl, other := split(w)
	n := w.total() + w.dropped
	okPct := 0.0
	if n > 0 {
		okPct = 100 * float64(ok) / float64(n)
	}
	return fmt.Sprintf("%d,%d,%.2f,%d,%d,%d,%d,%d,%.0f,%.1f,%.1f,%.1f,%.1f,%.1f,%.1f", st.rate, n, okPct, unav, exh, dl, other, w.dropped,
		float64(ok)/st.dur.Seconds(), pct(w.send, .5), pct(w.send, .95), pct(w.send, .99), pct(w.get, .5), pct(w.get, .95), pct(w.get, .99))
}
