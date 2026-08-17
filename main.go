package main

import (
	"crypto/rand"
	"crypto/subtle"
	_ "embed"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

//go:embed index.html
var pageHTML []byte

const (
	doubleWindow = 300 * time.Millisecond // окно, внутри которого 2 клика = двойной
	idleTimeout  = 5 * time.Second        // тишина -> чёрный
	maxClients   = 20                     // максимум одновременных зрителей
	reqPerMin    = 60                     // лимит запросов с одного IP
)

// ---------------------------------------------------------------- Hub (SSE)

type Hub struct {
	mu      sync.Mutex
	clients map[chan string]struct{}
	state   string
}

func NewHub() *Hub {
	return &Hub{clients: make(map[chan string]struct{}), state: "black"}
}

func (h *Hub) Set(s string) {
	h.mu.Lock()
	h.state = s
	for c := range h.clients {
		select {
		case c <- s:
		default: // медленный клиент — пропускаем кадр
		}
	}
	h.mu.Unlock()
	log.Println("state:", s)
}

func (h *Hub) Sub() (ch chan string, current string, ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.clients) >= maxClients {
		return nil, "", false
	}
	ch = make(chan string, 8)
	h.clients[ch] = struct{}{}
	return ch, h.state, true
}

func (h *Hub) Unsub(ch chan string) {
	h.mu.Lock()
	delete(h.clients, ch)
	h.mu.Unlock()
}

// ------------------------------------------------------- Конечный автомат

// fsm получает моменты кликов и переводит их в цвета.
// nil-канал в select блокируется вечно — это заменяет ручную работу с таймерами.
func fsm(clicks <-chan time.Time, h *Hub) {
	var burst, idle <-chan time.Time
	pending := 0

	for {
		select {
		case <-clicks:
			pending++
			idle = nil
			if pending == 1 {
				burst = time.After(doubleWindow)
			} else {
				burst, pending = nil, 0
				h.Set("red")
				idle = time.After(idleTimeout)
			}

		case <-burst:
			burst = nil
			if pending == 1 {
				pending = 0
				h.Set("green")
				idle = time.After(idleTimeout)
			}

		case <-idle:
			idle = nil
			h.Set("black")
		}
	}
}

// ------------------------------------------------------------ Rate limiter

type limiter struct {
	mu   sync.Mutex
	hits map[string][]time.Time
}

func newLimiter() *limiter { return &limiter{hits: make(map[string][]time.Time)} }

func (l *limiter) allow(ip string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	kept := l.hits[ip][:0]
	for _, t := range l.hits[ip] {
		if now.Sub(t) < time.Minute {
			kept = append(kept, t)
		}
	}
	if len(kept) >= reqPerMin {
		l.hits[ip] = kept
		return false
	}
	l.hits[ip] = append(kept, now)
	return true
}

func (l *limiter) gc() {
	for range time.Tick(5 * time.Minute) {
		l.mu.Lock()
		for ip, ts := range l.hits {
			if len(ts) == 0 || time.Since(ts[len(ts)-1]) > time.Minute {
				delete(l.hits, ip)
			}
		}
		l.mu.Unlock()
	}
}

func clientIP(r *http.Request) string {
	// туннель приходит на localhost, поэтому заголовкам можно доверять
	if v := r.Header.Get("Cf-Connecting-Ip"); v != "" {
		return v
	}
	if v := r.Header.Get("X-Forwarded-For"); v != "" {
		return strings.TrimSpace(strings.Split(v, ",")[0])
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// ------------------------------------------------------------------- HTTP

func sse(w http.ResponseWriter, r *http.Request, h *Hub) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}
	ch, current, ok := h.Sub()
	if !ok {
		http.Error(w, "too many viewers", http.StatusServiceUnavailable)
		return
	}
	defer h.Unsub(ch)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no") // не буферизовать на прокси
	fmt.Fprintf(w, "retry: 2000\ndata: %s\n\n", current)
	flusher.Flush()

	ping := time.NewTicker(20 * time.Second)
	defer ping.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case s := <-ch:
			fmt.Fprintf(w, "data: %s\n\n", s)
			flusher.Flush()
		case <-ping.C:
			fmt.Fprint(w, ": ping\n\n") // держим соединение живым
			flusher.Flush()
		}
	}
}

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "адрес прослушивания")
	token := flag.String("token", "", "секретный токен (пустой = сгенерировать)")
	flag.Parse()

	if *token == "" {
		b := make([]byte, 16)
		if _, err := rand.Read(b); err != nil {
			log.Fatal(err)
		}
		*token = hex.EncodeToString(b)
	}
	secret := []byte(*token)

	hub := NewHub()
	clicks := make(chan time.Time, 64)
	go WatchClicks(clicks) // платформо-зависимый захват кликов
	go fsm(clicks, hub)

	lim := newLimiter()
	go lim.gc()

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		rest, ok := strings.CutPrefix(r.URL.Path, "/s/")
		if !ok {
			http.NotFound(w, r)
			return
		}
		got, tail, _ := strings.Cut(rest, "/")
		if subtle.ConstantTimeCompare([]byte(got), secret) != 1 {
			http.NotFound(w, r) // никаких намёков, что токен вообще существует
			return
		}
		if !lim.allow(clientIP(r)) {
			http.Error(w, "too many requests", http.StatusTooManyRequests)
			return
		}

		switch tail {
		case "":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Write(pageHTML)
		case "events":
			sse(w, r, hub)
		default:
			http.NotFound(w, r)
		}
	})

	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		// WriteTimeout не ставим — он рвал бы SSE-соединения
	}

	log.Printf("слушаю http://%s/s/%s", *addr, *token)
	log.Fatal(srv.ListenAndServe())
}
