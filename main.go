package main

import (
	"cmp"
	"context"
	_ "embed"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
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
	gnet "github.com/shirou/gopsutil/v4/net"
	"github.com/shirou/gopsutil/v4/process"
	"github.com/shirou/gopsutil/v4/sensors"
)

//go:embed monitor.html
var page []byte

func main() {
	m := &monitor{}
	m.start(time.Second)

	http.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(page)
	})
	http.HandleFunc("GET /ws", m.serveWS)

	l, err := listen()
	if err != nil {
		log.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if port != preferredPort {
		log.Printf("port %d is taken, using %d", preferredPort, port)
	}
	log.Printf("http://localhost:%d", port)
	log.Fatal(http.Serve(l, nil))
}

const preferredPort = 8080

// listen takes 8080 if free, otherwise any free port.
func listen() (net.Listener, error) {
	if l, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(preferredPort)); err == nil {
		return l, nil
	}
	return net.Listen("tcp", "127.0.0.1:0")
}

// serveWS streams stats to each connected client.
func (m *monitor) serveWS(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, nil) // Rejects cross-origin requests by default.
	if err != nil {
		return
	}
	defer c.CloseNow()

	ctx := c.CloseRead(r.Context()) // Cancelled when the client disconnects.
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

// Stats

type Usage struct {
	Used    uint64  `json:"used"`
	Total   uint64  `json:"total"`
	Percent float64 `json:"percent"`
}

// newUsage keeps the percentage consistent with the displayed totals.
func newUsage(used, total uint64) Usage {
	u := Usage{Used: used, Total: total}
	if total > 0 {
		u.Percent = float64(used) / float64(total) * 100
	}
	return u
}

type Disk struct {
	Mount string `json:"mount"`
	FS    string `json:"fs"`
	Usage
}

type Proc struct {
	PID  int32   `json:"pid"`
	Name string  `json:"name"`
	CPU  float64 `json:"cpu"` // Percent of one core; can exceed 100.
	RSS  uint64  `json:"rss"`
}

type Stats struct {
	Hostname  string     `json:"hostname"`
	OS        string     `json:"os"`
	Kernel    string     `json:"kernel"`
	Uptime    uint64     `json:"uptime"`
	CPUModel  string     `json:"cpuModel"`
	Cores     int        `json:"cores"`   // physical
	Threads   int        `json:"threads"` // logical CPUs
	Device    Device     `json:"device"`
	GPUs      []GPU      `json:"gpus"`
	CPU       float64    `json:"cpu"`
	Temp      float64    `json:"temp"` // Hottest CPU sensor in °C, or 0 if unavailable.
	Load      [3]float64 `json:"load"` // 1, 5, and 15 minute averages.
	Mem       Usage      `json:"mem"`
	Swap      Usage      `json:"swap"`
	Battery   *Battery   `json:"battery"`
	Disks     []Disk     `json:"disks"`
	DiskRead  uint64     `json:"diskRead"` // Bytes per second across physical disks.
	DiskWrite uint64     `json:"diskWrite"`
	NetDown   uint64     `json:"netDown"`
	NetUp     uint64     `json:"netUp"`
	Procs     int        `json:"procs"`
	Running   int        `json:"running"`
	TopCPU    []Proc     `json:"topCpu"`
	TopMem    []Proc     `json:"topMem"`
}

// Refresh process data every three samples.
const procEvery = 3

// Share one sampler across all clients.
type monitor struct {
	mu    sync.RWMutex
	stats Stats

	// Sampling goroutine state.
	tick     int
	lastAt   time.Time
	lastNet  gnet.IOCountersStat
	lastDisk [2]uint64 // Read and write bytes.
	handles  map[int32]*process.Process
}

func (m *monitor) get() Stats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.stats
}

// Take an initial sample, then sample in the background.
func (m *monitor) start(every time.Duration) {
	m.initStatic()
	m.sample()
	go func() {
		for range time.Tick(every) {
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
	m.stats.Cores, _ = cpu.Counts(false)
	m.stats.Threads, _ = cpu.Counts(true)
	m.stats.Device = readDevice()
	m.stats.GPUs = readGPUs()
}

func (m *monitor) sample() {
	ctx := context.Background()
	s := m.stats // Only the sampler writes this snapshot.
	now := time.Now()
	secs := now.Sub(m.lastAt).Seconds()
	first := m.lastAt.IsZero()

	if up, err := host.UptimeWithContext(ctx); err == nil {
		s.Uptime = up
	}
	if p, err := cpu.PercentWithContext(ctx, 0, false); err == nil && len(p) > 0 {
		s.CPU = p[0]
	}
	s.Temp = cpuTemp(ctx)
	if l, err := load.AvgWithContext(ctx); err == nil {
		s.Load = [3]float64{l.Load1, l.Load5, l.Load15}
	}
	if v, err := mem.VirtualMemoryWithContext(ctx); err == nil {
		s.Mem = newUsage(v.Used, v.Total)
	}
	if v, err := mem.SwapMemoryWithContext(ctx); err == nil {
		s.Swap = newUsage(v.Used, v.Total)
	}

	s.Battery = readBattery()

	s.Disks = nil
	if parts, err := disk.PartitionsWithContext(ctx, false); err == nil {
		seen := map[string]bool{}
		for _, p := range parts {
			if p.Fstype == "squashfs" || seen[p.Device] { // Skip duplicate devices and squashfs mounts.
				continue
			}
			seen[p.Device] = true
			if u, err := disk.UsageWithContext(ctx, p.Mountpoint); err == nil {
				s.Disks = append(s.Disks, Disk{p.Mountpoint, p.Fstype, newUsage(u.Used, u.Total)})
			}
		}
	}

	if io, err := gnet.IOCountersWithContext(ctx, false); err == nil && len(io) > 0 {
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

	if m.tick%procEvery == 0 { // Process scans are expensive.
		s.Procs, s.TopMem, s.TopCPU = m.processes(ctx, 5)
	}
	s.Running = procsRunning()
	m.tick++
	m.lastAt = now

	m.mu.Lock()
	m.stats = s
	m.mu.Unlock()
}

// rate returns bytes per second, or zero after a counter reset.
func rate(cur, prev uint64, secs float64) uint64 {
	if cur < prev || secs <= 0 {
		return 0
	}
	return uint64(float64(cur-prev) / secs)
}

// cpuTemp returns the hottest CPU sensor, or zero when unavailable.
func cpuTemp(ctx context.Context) float64 {
	temps, _ := sensors.TemperaturesWithContext(ctx) // Keep partial readings.
	var hottest float64
	for _, t := range temps {
		for _, prefix := range []string{"coretemp", "k10temp", "zenpower", "cpu_thermal", "x86_pkg_temp"} {
			if strings.HasPrefix(t.SensorKey, prefix) && t.Temperature > hottest {
				hottest = t.Temperature
			}
		}
	}
	return hottest
}

// diskIO sums whole-disk counters to avoid double-counting partitions.
func diskIO(ctx context.Context) (rd, wr uint64) {
	counters, err := disk.IOCountersWithContext(ctx)
	if err != nil {
		return 0, 0
	}
	for name, c := range counters {
		if _, err := os.Stat("/sys/block/" + name); err != nil { // Skip non-disk devices.
			continue
		}
		if strings.HasPrefix(name, "loop") || strings.HasPrefix(name, "ram") ||
			strings.HasPrefix(name, "zram") || strings.HasPrefix(name, "dm-") {
			continue
		}
		rd += c.ReadBytes
		wr += c.WriteBytes
	}
	return rd, wr
}

// processes returns total count and top processes by memory and CPU.
// Reused handles let gopsutil calculate CPU deltas.
func (m *monitor) processes(ctx context.Context, n int) (total int, byMem, byCPU []Proc) {
	pids, err := process.PidsWithContext(ctx)
	if err != nil {
		return 0, nil, nil
	}
	next := make(map[int32]*process.Process, len(pids)) // Drop exited PIDs each scan.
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
			continue // Process exited during the scan.
		}
		next[pid] = p
		if !known || pct < 0 { // Prime new handles and handle PID reuse.
			pct = 0
		}
		name, err := p.NameWithContext(ctx)
		if err != nil {
			continue
		}
		var rss uint64
		if mi, err := p.MemoryInfoWithContext(ctx); err == nil {
			rss = mi.RSS
		}
		all = append(all, Proc{pid, name, pct, rss})
	}
	m.handles = next

	byMem = topN(all, n, func(a, b Proc) int { return cmp.Compare(b.RSS, a.RSS) })
	byCPU = topN(all, n, func(a, b Proc) int { return cmp.Compare(b.CPU, a.CPU) })
	byCPU = slices.DeleteFunc(byCPU, func(p Proc) bool { return p.CPU < 0.1 }) // Hide idle processes.
	return len(pids), byMem, byCPU
}

func topN(all []Proc, n int, order func(a, b Proc) int) []Proc {
	s := slices.Clone(all)
	slices.SortFunc(s, order)
	return s[:min(n, len(s))]
}

// procsRunning reads the runnable task count from Linux /proc/stat.
func procsRunning() int {
	for _, l := range strings.Split(read("/proc/stat"), "\n") {
		if v, ok := strings.CutPrefix(l, "procs_running "); ok {
			n, _ := strconv.Atoi(v)
			return n
		}
	}
	return 0
}

// Hardware metadata comes from Linux sysfs; unsupported systems return empty values.

type Device struct {
	Vendor  string `json:"vendor"`
	Product string `json:"product"`
	Board   string `json:"board"`
	BIOS    string `json:"bios"`
}

type GPU struct {
	Name   string `json:"name"`
	Driver string `json:"driver"`
}

type Battery struct {
	Percent   int    `json:"percent"`
	Status    string `json:"status"`
	Remaining uint64 `json:"remaining"` // Seconds until full or empty; zero if unknown.
}

func read(path string) string {
	b, _ := os.ReadFile(path)
	return strings.TrimSpace(string(b))
}

func readNum(path string) uint64 {
	n, _ := strconv.ParseUint(read(path), 10, 64)
	return n
}

func readDevice() Device {
	const dmi = "/sys/class/dmi/id/"
	return Device{
		Vendor:  read(dmi + "sys_vendor"),
		Product: read(dmi + "product_name"),
		Board:   read(dmi + "board_name"),
		BIOS:    read(dmi + "bios_version"),
	}
}

var gpuVendors = map[string]string{"0x10de": "NVIDIA", "0x8086": "Intel", "0x1002": "AMD"}

func readGPUs() []GPU {
	var gpus []GPU
	cards, _ := filepath.Glob("/sys/class/drm/card[0-9]/device")
	for _, c := range cards {
		vendor := gpuVendors[read(c+"/vendor")]
		name := strings.TrimSpace(vendor + " " + read(c+"/device"))
		if slot, err := filepath.EvalSymlinks(c); err == nil {
			if n := lspciName(slot); n != "" {
				name = vendor + " " + n
			}
		}
		g := GPU{Name: name}
		if d, err := os.Readlink(c + "/driver"); err == nil {
			g.Driver = filepath.Base(d)
		}
		gpus = append(gpus, g)
	}
	return gpus
}

// lspciName looks up a device name with lspci, when available.
func lspciName(sysfsPath string) string {
	out, err := exec.Command("lspci", "-mm", "-s", filepath.Base(sysfsPath)).Output()
	if err != nil {
		return ""
	}
	return parseLspci(string(out))
}

// parseLspci extracts the device name from one lspci -mm line.
func parseLspci(line string) string {
	f := strings.Split(line, `"`)
	if len(f) < 6 {
		return ""
	}
	return f[5]
}

func readBattery() *Battery {
	dirs, _ := filepath.Glob("/sys/class/power_supply/BAT*")
	if len(dirs) == 0 {
		return nil
	}
	return batteryAt(dirs[0])
}

func batteryAt(dir string) *Battery {
	b := &Battery{Status: read(dir + "/status")}
	b.Percent, _ = strconv.Atoi(read(dir + "/capacity"))

	// Energy/power and charge/current use the same time formula.
	now, full, rate := readNum(dir+"/energy_now"), readNum(dir+"/energy_full"), readNum(dir+"/power_now")
	if rate == 0 {
		now, full, rate = readNum(dir+"/charge_now"), readNum(dir+"/charge_full"), readNum(dir+"/current_now")
	}
	if rate > 0 {
		switch {
		case b.Status == "Discharging":
			b.Remaining = now * 3600 / rate
		case b.Status == "Charging" && full > now:
			b.Remaining = (full - now) * 3600 / rate
		}
	}
	return b
}
