package main

import (
	"cmp"
	"context"
	_ "embed"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/host"
	"github.com/shirou/gopsutil/v4/load"
	"github.com/shirou/gopsutil/v4/mem"
	"github.com/shirou/gopsutil/v4/net"
	"github.com/shirou/gopsutil/v4/process"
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

type Disk struct {
	Mount string `json:"mount"`
	FS    string `json:"fs"`
	Usage
}

type Proc struct {
	PID  int32   `json:"pid"`
	Name string  `json:"name"`
	CPU  float64 `json:"cpu"`
	RSS  uint64  `json:"rss"`
}

type Stats struct {
	Hostname  string     `json:"hostname"`
	OS        string     `json:"os"`
	Kernel    string     `json:"kernel"`
	Uptime    uint64     `json:"uptime"`
	CPUModel  string     `json:"cpuModel"`
	Cores     int        `json:"cores"`
	CPU       float64    `json:"cpu"`
	Load      [3]float64 `json:"load"`
	Mem       Usage      `json:"mem"`
	Swap      Usage      `json:"swap"`
	Disks     []Disk     `json:"disks"`
	DiskRead  uint64     `json:"diskRead"`
	DiskWrite uint64     `json:"diskWrite"`
	NetDown   uint64     `json:"netDown"`
	NetUp     uint64     `json:"netUp"`
	Procs     int        `json:"procs"`
	Running   int        `json:"running"`
	TopCPU    []Proc     `json:"topCpu"`
	TopMem    []Proc     `json:"topMem"`
}

const procEvery = 3

type monitor struct {
	mu       sync.RWMutex
	stats    Stats
	tick     int
	lastAt   time.Time
	lastNet  net.IOCountersStat
	lastDisk [2]uint64
	handles  map[int32]*process.Process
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
	s := m.stats
	now := time.Now()
	secs := now.Sub(m.lastAt).Seconds()
	first := m.lastAt.IsZero()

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

	s.Disks = nil
	if parts, err := disk.PartitionsWithContext(ctx, false); err == nil {
		seen := map[string]bool{}
		for _, part := range parts {
			if part.Fstype == "squashfs" || seen[part.Device] {
				continue
			}
			seen[part.Device] = true
			if usage, err := disk.UsageWithContext(ctx, part.Mountpoint); err == nil {
				s.Disks = append(s.Disks, Disk{part.Mountpoint, part.Fstype, Usage{usage.Used, usage.Total, usage.UsedPercent}})
			}
		}
	}

	if io, err := net.IOCountersWithContext(ctx, false); err == nil && len(io) > 0 {
		if !first {
			s.NetDown = rate(io[0].BytesRecv, m.lastNet.BytesRecv, secs)
			s.NetUp = rate(io[0].BytesSent, m.lastNet.BytesSent, secs)
		}
		m.lastNet = io[0]
	}

	r, w := diskIO(ctx)
	if !first {
		s.DiskRead = rate(r, m.lastDisk[0], secs)
		s.DiskWrite = rate(w, m.lastDisk[1], secs)
	}
	m.lastDisk = [2]uint64{r, w}

	if m.tick%procEvery == 0 {
		s.Procs, s.TopMem, s.TopCPU = m.processes(ctx, 5)
	}
	s.Running = procsRunning()
	m.tick++
	m.lastAt = now

	m.mu.Lock()
	m.stats = s
	m.mu.Unlock()
}

func rate(current, previous uint64, seconds float64) uint64 {
	if current < previous || seconds <= 0 {
		return 0
	}
	return uint64(float64(current-previous) / seconds)
}

func diskIO(ctx context.Context) (read, write uint64) {
	counters, err := disk.IOCountersWithContext(ctx)
	if err != nil {
		return 0, 0
	}
	for name, counter := range counters {
		if _, err := os.Stat("/sys/block/" + name); err != nil {
			continue
		}
		if strings.HasPrefix(name, "loop") || strings.HasPrefix(name, "ram") ||
			strings.HasPrefix(name, "zram") || strings.HasPrefix(name, "dm-") {
			continue
		}
		read += counter.ReadBytes
		write += counter.WriteBytes
	}
	return read, write
}

func (m *monitor) processes(ctx context.Context, n int) (total int, byMem, byCPU []Proc) {
	pids, err := process.PidsWithContext(ctx)
	if err != nil {
		return 0, nil, nil
	}
	next := make(map[int32]*process.Process, len(pids))
	all := make([]Proc, 0, len(pids))
	for _, pid := range pids {
		p, known := m.handles[pid]
		if !known {
			if p, err = process.NewProcessWithContext(ctx, pid); err != nil {
				continue
			}
		}
		pct, err := p.PercentWithContext(ctx, 0)
		if err != nil {
			continue
		}
		next[pid] = p
		if !known || pct < 0 {
			pct = 0
		}
		name, err := p.NameWithContext(ctx)
		if err != nil {
			continue
		}
		var rss uint64
		if info, err := p.MemoryInfoWithContext(ctx); err == nil {
			rss = info.RSS
		}
		all = append(all, Proc{pid, name, pct, rss})
	}
	m.handles = next

	byMem = topN(all, n, func(a, b Proc) int { return cmp.Compare(b.RSS, a.RSS) })
	byCPU = topN(all, n, func(a, b Proc) int { return cmp.Compare(b.CPU, a.CPU) })
	byCPU = slices.DeleteFunc(byCPU, func(p Proc) bool { return p.CPU < 0.1 })
	return len(pids), byMem, byCPU
}

func topN(all []Proc, n int, order func(a, b Proc) int) []Proc {
	items := slices.Clone(all)
	slices.SortFunc(items, order)
	return items[:min(n, len(items))]
}

func procsRunning() int {
	for _, line := range strings.Split(read("/proc/stat"), "\n") {
		if value, ok := strings.CutPrefix(line, "procs_running "); ok {
			n, _ := strconv.Atoi(value)
			return n
		}
	}
	return 0
}

func read(path string) string {
	data, _ := os.ReadFile(path)
	return strings.TrimSpace(string(data))
}
