package agent

import (
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"
)

// Long work that lives in the agent's process, or in a command it started:
// replacing the agent, or the container the command runs in, would cut it.

// Work is one such operation.
type Work struct {
	What  string    `json:"what"`
	Since time.Time `json:"since"`
}

func (w Work) String() string {
	return fmt.Sprintf("%s (since %s UTC)", w.What, w.Since.UTC().Format("2006-01-02 15:04"))
}

var work struct {
	mu   sync.Mutex
	list []*Work
}

// working records an operation until the returned function is called.
func working(f string, a ...any) (done func()) {
	w := &Work{What: fmt.Sprintf(f, a...), Since: time.Now().UTC()}
	work.mu.Lock()
	defer work.mu.Unlock()
	work.list = append(work.list, w)
	return func() {
		work.mu.Lock()
		defer work.mu.Unlock()
		work.list = slices.DeleteFunc(work.list, func(x *Work) bool { return x == w })
	}
}

// currentWork lists what runs now, oldest first.
func currentWork() []Work {
	work.mu.Lock()
	defer work.mu.Unlock()
	out := make([]Work, 0, len(work.list))
	for _, w := range work.list {
		out = append(out, *w)
	}
	// A migration that only follows changes goes on after a restart; a table
	// it copies starts again.
	migrationRunsMu.Lock()
	defer migrationRunsMu.Unlock()
	for db, m := range migrationRuns {
		if st := m.e.Status(); st.Running && len(st.Active) > 0 {
			out = append(out, Work{What: "copy of tables into database " + db, Since: m.started})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Since.Before(out[j].Since) })
	return out
}
