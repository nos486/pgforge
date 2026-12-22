package tune

import (
	"math"
	"strconv"
)

// Hardware is what one database server has. OtherMB is the memory the
// services next to PostgreSQL need (etcd, HAProxy, the controller...).
type Hardware struct {
	RAMMB   int `json:"ram_mb"`
	CPUs    int `json:"cpus"`
	OtherMB int `json:"other_mb,omitempty"`
}

// Nominal turns the memory a kernel reports into the size of the machine: a
// 64 GB server reports a few percent less, and would otherwise be tuned like
// a 32 GB one.
func Nominal(ramMB int) int {
	for _, b := range table {
		n := b.RAMGB * 1024
		if ramMB >= n*94/100 && ramMB <= n*103/100 {
			return n
		}
	}
	return ramMB
}

// usable is the memory PostgreSQL can count on. A small neighbour (etcd on a
// big server) does not change the size class.
func (h Hardware) usable() int {
	n := Nominal(h.RAMMB)
	if h.OtherMB*100 > 3*n {
		return max(n-h.OtherMB, 1024)
	}
	return n
}

// ShmMB is the size of /dev/shm in the PostgreSQL container: an eighth of the
// memory, in whole GB. Parallel queries keep their hash tables there and a
// parallel VACUUM its list of dead rows (up to maintenance_work_mem), and they
// fail with "could not resize shared memory segment" when it is full. It is an
// upper limit; only what is used takes memory.
func ShmMB(ramMB int) int {
	return min(max(Nominal(ramMB)/8/1024*1024, 2048), 64*1024)
}

// Connections is the connection count of the plan §10 table for this server.
func (h Hardware) Connections() int {
	n, _ := strconv.Atoi(Recommend(h.usable())["max_connections"])
	return n
}

// PerServer lists the parameters ForServer sizes, in display order. All of
// them may differ between the servers of a cluster.
var PerServer = []string{
	"shared_buffers", "effective_cache_size", "work_mem", "maintenance_work_mem", "autovacuum_work_mem", "huge_pages",
	"max_parallel_workers", "max_parallel_workers_per_gather", "autovacuum_max_workers",
}

// ForServer sizes the PerServer parameters for one machine: shared_buffers
// and effective_cache_size follow its memory (25% and 75%), the rest comes
// from the plan §10 table, with parallel workers following the CPU count
// when it is known.
func ForServer(h Hardware) map[string]string {
	ram := h.usable()
	rec := Recommend(ram)
	out := map[string]string{}
	for _, k := range PerServer {
		out[k] = rec[k]
	}
	step := 1024 // MB
	if ram < 32*1024 {
		step = 128
	}
	round := func(mb float64) string {
		return FormatBytes(int64(max(step, int(math.Round(mb/float64(step)))*step)) << 20)
	}
	out["shared_buffers"] = round(float64(ram) / 4)
	out["effective_cache_size"] = round(float64(ram) * 3 / 4)
	if h.CPUs > 0 {
		par := min(max(h.CPUs, 2), 64)
		out["max_parallel_workers"] = strconv.Itoa(par)
		out["max_parallel_workers_per_gather"] = strconv.Itoa(min(atoi(rec["max_parallel_workers_per_gather"], 2), max(1, par/2)))
	}
	return out
}
