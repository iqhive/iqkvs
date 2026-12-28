// Package machine captures the profile of the machine a benchmark ran on.
//
// the design requires every performance target to be stated
// against a named machine so that it can be falsified, and section 9 says
// that a hosted CI runner is never a reference machine. Capturing the profile
// mechanically is what makes both rules checkable: a result carries the
// machine it came from, and the machine carries whether it is authoritative.
package machine

import (
	"bufio"
	"encoding/json"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// Profile describes one machine. The fields are those the design
// requires, plus the honesty fields: whether the machine is dedicated hardware
// and whether anything else is running on it.
type Profile struct {
	Name string `json:"name"`
	Role string `json:"role"`

	// Provisional is true when this machine may not be quoted as authoritative:
	// it is virtualised, shares a host, has an unpinned frequency governor, or
	// has not been qualified. A result from a provisional machine is real, but
	// it may not be used to freeze a default or to make a public claim.
	Provisional bool   `json:"provisional"`
	Caveat      string `json:"caveat,omitempty"`
	Status      string `json:"status,omitempty"` // e.g. "unprocured"

	Virtualization string `json:"virtualization,omitempty"`
	SharedHost     bool   `json:"shared_host"`

	// Left out when nothing was captured, because an empty CPU would otherwise
	// be written as one without simultaneous multithreading.
	CPU    CPU    `json:"cpu,omitzero"`
	NUMA   NUMA   `json:"numa,omitzero"`
	Cache  Cache  `json:"cache,omitzero"`
	Memory Memory `json:"memory,omitzero"`

	Kernel   string `json:"kernel,omitempty"`
	Governor string `json:"governor,omitempty"`
	Turbo    string `json:"turbo,omitempty"`

	Go Go `json:"go"`

	Collected string `json:"collected,omitempty"`
}

// CPU describes the processor. Microcode matters because it changes the cost of
// speculation barriers, which changes hot-path measurements.
type CPU struct {
	Model         string `json:"model,omitempty"`
	Microcode     string `json:"microcode,omitempty"`
	PhysicalCores int    `json:"physical_cores,omitempty"`
	Threads       int    `json:"threads,omitempty"`
	SMT           bool   `json:"smt"`
	VisibleCPUs   int    `json:"visible_cpus,omitempty"`
}

// NUMA describes the memory topology. A result from a machine with more than
// one node is not comparable with one from a single node without saying so.
type NUMA struct {
	Nodes int `json:"nodes,omitempty"`
}

// Cache records the sizes that decide where a working set stops fitting.
type Cache struct {
	L1D string `json:"l1d,omitempty"`
	L2  string `json:"l2,omitempty"`
	L3  string `json:"l3,omitempty"`
}

// Memory records installed memory in bytes.
type Memory struct {
	Bytes int64 `json:"bytes,omitempty"`
}

// Go records the toolchain, because the compiler decides inlining and escape
// analysis, and the microarchitecture level decides which instructions exist.
type Go struct {
	Version    string `json:"version"`
	GOOS       string `json:"goos"`
	GOARCH     string `json:"goarch"`
	ArchLevel  string `json:"arch_level,omitempty"`
	GOMAXPROCS int    `json:"gomaxprocs"`
}

// Public returns p without its description of the hardware and the kernel.
//
// The bench-release workflow uploads a run's artifacts, which from a public
// repository publishes them, and what a machine is made of is private. The
// fields kept are named rather than the ones dropped, so that a field Profile
// grows is not published until somebody decides it may be.
func Public(p Profile) Profile {
	return Profile{
		Name:        p.Name,
		Role:        p.Role,
		Provisional: p.Provisional,
		Caveat:      p.Caveat,
		Status:      p.Status,
		SharedHost:  p.SharedHost,
		Go:          p.Go,
		Collected:   p.Collected,
	}
}

// Capture reads what it can about the current machine. Fields it cannot
// determine are left empty rather than guessed: an absent value is honest, an
// invented one corrupts the record.
func Capture(name, role string) Profile {
	p := Profile{
		Name:      name,
		Role:      role,
		Collected: time.Now().UTC().Format(time.RFC3339),
		Go: Go{
			Version:    runtime.Version(),
			GOOS:       runtime.GOOS,
			GOARCH:     runtime.GOARCH,
			ArchLevel:  archLevel(),
			GOMAXPROCS: runtime.GOMAXPROCS(0),
		},
	}
	p.CPU.VisibleCPUs = runtime.NumCPU()

	p.Kernel = strings.TrimSpace(output("uname", "-r"))
	p.Virtualization = strings.TrimSpace(output("systemd-detect-virt"))
	p.Governor = strings.TrimSpace(readFile("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"))
	if boost := strings.TrimSpace(readFile("/sys/devices/system/cpu/cpufreq/boost")); boost != "" {
		p.Turbo = map[string]string{"1": "on", "0": "off"}[boost]
	}

	readLscpu(&p)
	readCPUInfo(&p)
	readMemInfo(&p)

	p.SharedHost = p.Virtualization != "" && p.Virtualization != "none"
	p.Provisional = p.SharedHost || p.Governor != "performance"
	p.Caveat = caveat(p)
	return p
}

func caveat(p Profile) string {
	var reasons []string
	if p.Virtualization != "" && p.Virtualization != "none" {
		reasons = append(reasons, "runs inside "+p.Virtualization)
	}
	if p.Governor != "" && p.Governor != "performance" {
		reasons = append(reasons, "frequency governor is "+p.Governor)
	}
	if len(reasons) == 0 {
		return ""
	}
	return "Not authoritative: " + strings.Join(reasons, "; ") +
		". Results are usable for relative comparison, not for freezing a default or making a public claim."
}

func archLevel() string {
	switch runtime.GOARCH {
	case "amd64":
		return os.Getenv("GOAMD64")
	case "arm64":
		return os.Getenv("GOARM64")
	default:
		return ""
	}
}

func readLscpu(p *Profile) {
	out := output("lscpu")
	if out == "" {
		return
	}
	var threadsPerCore, coresPerSocket, sockets int
	for line := range strings.SplitSeq(out, "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key, value = strings.TrimSpace(key), strings.TrimSpace(value)
		switch key {
		case "Model name":
			p.CPU.Model = value
		case "Thread(s) per core":
			threadsPerCore = atoi(value)
		case "Core(s) per socket":
			coresPerSocket = atoi(value)
		case "Socket(s)":
			sockets = atoi(value)
		case "NUMA node(s)":
			p.NUMA.Nodes = atoi(value)
		case "L1d cache":
			p.Cache.L1D = value
		case "L2 cache":
			p.Cache.L2 = value
		case "L3 cache":
			p.Cache.L3 = value
		}
	}
	if coresPerSocket > 0 && sockets > 0 {
		p.CPU.PhysicalCores = coresPerSocket * sockets
	}
	if threadsPerCore > 0 && p.CPU.PhysicalCores > 0 {
		p.CPU.Threads = p.CPU.PhysicalCores * threadsPerCore
		p.CPU.SMT = threadsPerCore > 1
	}
}

func readCPUInfo(p *Profile) {
	f, err := os.Open("/proc/cpuinfo")
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		key, value, ok := strings.Cut(sc.Text(), ":")
		if !ok {
			continue
		}
		if strings.TrimSpace(key) == "microcode" {
			p.CPU.Microcode = strings.TrimSpace(value)
			return
		}
	}
}

func readMemInfo(p *Profile) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		key, value, ok := strings.Cut(sc.Text(), ":")
		if !ok || strings.TrimSpace(key) != "MemTotal" {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) >= 1 {
			if kb, err := strconv.ParseInt(fields[0], 10, 64); err == nil {
				p.Memory.Bytes = kb * 1024
			}
		}
		return
	}
}

// Marshal makes machine profiles portable without depending on output paths.
func (p Profile) Marshal() ([]byte, error) {
	b, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

func output(name string, args ...string) string {
	out, err := exec.Command(name, args...).Output()
	if err != nil {
		return ""
	}
	return string(out)
}

func readFile(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return string(b)
}

func atoi(s string) int {
	n, err := strconv.Atoi(strings.Fields(s)[0])
	if err != nil {
		return 0
	}
	return n
}
