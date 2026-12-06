package main

import (
	"context"
	_ "embed"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/host"
	"github.com/shirou/gopsutil/v4/load"
	"github.com/shirou/gopsutil/v4/mem"
)

//go:embed monitor.html
var page []byte

func main() {
	m := &monitor{}
	m.start(time.Second)

	http.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(page)
	})
	http.HandleFunc("GET /ws", m.serveWS)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	log.Println("http://localhost:" + port)
	log.Fatal(http.ListenAndServe("127.0.0.1:"+port, nil))
}

func (m *monitor) serveWS(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer c.CloseNow()

	ctx := c.CloseRead(r.Context())
	tick := time.NewTicker(time.Second)
	defer tick.Stop()

	for {
		wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := wsjson.Write(wctx, c, m.get())
		cancel()
		if err != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

type Usage struct {
	Used    uint64  `json:"used"`
	Total   uint64  `json:"total"`
	Percent float64 `json:"percent"`
}

type Stats struct {
	Hostname string     `json:"hostname"`
	OS       string     `json:"os"`
	Kernel   string     `json:"kernel"`
	Uptime   uint64     `json:"uptime"`
	CPUModel string     `json:"cpuModel"`
	Cores    int        `json:"cores"`
	CPU      float64    `json:"cpu"`
	Load     [3]float64 `json:"load"`
	Mem      Usage      `json:"mem"`
	Swap     Usage      `json:"swap"`
}

type monitor struct {
	mu    sync.RWMutex
	stats Stats
}

func (m *monitor) get() Stats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.stats
}

func (m *monitor) start(every time.Duration) {
	m.initStatic()
	m.sample()
	go func() {
		tick := time.NewTicker(every)
		defer tick.Stop()
		for range tick.C {
			m.sample()
		}
	}()
}

func (m *monitor) initStatic() {
	if h, err := host.Info(); err == nil {
		m.stats.Hostname = h.Hostname
		m.stats.OS = h.Platform + " " + h.PlatformVersion
		m.stats.Kernel = h.KernelVersion
	}
	if c, err := cpu.Info(); err == nil && len(c) > 0 {
		m.stats.CPUModel = c[0].ModelName
	}
	m.stats.Cores, _ = cpu.Counts(true)
}

func (m *monitor) sample() {
	ctx := context.Background()
	s := Stats{
		Hostname: m.stats.Hostname,
		OS:       m.stats.OS,
		Kernel:   m.stats.Kernel,
		CPUModel: m.stats.CPUModel,
		Cores:    m.stats.Cores,
	}

	if up, err := host.UptimeWithContext(ctx); err == nil {
		s.Uptime = up
	}
	if p, err := cpu.PercentWithContext(ctx, 0, false); err == nil && len(p) > 0 {
		s.CPU = p[0]
	}
	if l, err := load.AvgWithContext(ctx); err == nil {
		s.Load = [3]float64{l.Load1, l.Load5, l.Load15}
	}
	if v, err := mem.VirtualMemoryWithContext(ctx); err == nil {
		s.Mem = Usage{v.Used, v.Total, v.UsedPercent}
	}
	if v, err := mem.SwapMemoryWithContext(ctx); err == nil {
		s.Swap = Usage{v.Used, v.Total, v.UsedPercent}
	}

	m.mu.Lock()
	m.stats = s
	m.mu.Unlock()
}
