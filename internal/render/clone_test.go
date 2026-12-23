package render

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/spec"
)

// cloneRun runs clone_replica.sh with stand-ins for pgbackrest and
// pg_basebackup. plan has one line of shell for every run of pgbackrest; the
// last one is used again when the plan ends. Time passes in sleep and "lasts".
func cloneRun(t *testing.T, plan []string, prepare string, args ...string) (calls, out string, code int, data string) {
	t.Helper()
	c := example(t)
	dir := t.TempDir()
	script := find(mustNode(t, c, "pg-node1"), cloneScriptHost).Content
	body := strings.ReplaceAll(string(script), "/usr/lib/postgresql/", dir+"/pg/")
	bin := filepath.Join(dir, "bin")
	data = filepath.Join(dir, "data")
	pgbin := filepath.Join(dir, "pg", "18", "bin")
	for _, d := range []string{bin, data, pgbin, filepath.Join(dir, "wal")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	write := func(p, s string) {
		if err := os.WriteFile(p, []byte(s), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(dir, "clone.sh"), body)
	write(filepath.Join(dir, "now"), "1000000")
	write(filepath.Join(dir, "plan"), strings.Join(plan, "\n")+"\n")
	head := "#!/bin/sh\nT=" + dir + " D=" + data + "\nlasts() { echo $(($(cat $T/now) + $1)) > $T/now; }\n"
	write(filepath.Join(bin, "date"), head+"cat $T/now\n")
	write(filepath.Join(bin, "sleep"), head+"lasts $1; echo \"sleep $1\" >> $T/calls\n")
	write(filepath.Join(bin, "pgbackrest"), head+`echo "pgbackrest $*" >> $T/calls
case "$*" in
*" info") cat $T/info; exit ;;
*" repo-get "*) for f; do :; done; cat $T/$(basename $f) 2>/dev/null || exit 55; exit ;;
*" repo-ls "*) cat $T/ls 2>/dev/null; exit 0 ;;
esac
manifest() { echo 'backup-label="20261222-010101F"' > $D/backup.manifest; }
line=$(head -1 $T/plan)
[ $(wc -l < $T/plan) -eq 1 ] || sed -i 1d $T/plan
eval "$line"
`)
	write(filepath.Join(pgbin, "pg_basebackup"), head+`echo "pg_basebackup" >> $T/calls`+"\n")
	write(filepath.Join(pgbin, "psql"), head+`[ -f $T/tl ] || exit 2
case "$*" in
*IDENTIFY_SYSTEM) echo "7390|$(cat $T/tl)|0/3000000|" ;;
*) printf '%08X.history|' ${6##* }; cat $T/source.history; echo ;;
esac
`)
	write(filepath.Join(dir, "tl"), "1")
	write(filepath.Join(dir, "info"), pgbackrestInfo("00000001", "20261222-010101F"))
	write(filepath.Join(pgbin, "pg_isready"), head+"[ ! -f $T/no-source ]\n")
	write(filepath.Join(bin, "du"), head+"cat $T/size 2>/dev/null || echo 4\n")
	if prepare != "" {
		if o, err := exec.Command("sh", "-c", head+prepare).CombinedOutput(); err != nil {
			t.Fatalf("%v %s", err, o)
		}
	}
	cmd := exec.Command("sh", append([]string{filepath.Join(dir, "clone.sh")}, args...)...)
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "PGFORGE_DATA="+data, "PGFORGE_WAL="+filepath.Join(dir, "wal"))
	b, err := cmd.CombinedOutput()
	if err != nil {
		if cmd.ProcessState == nil {
			t.Fatal(err)
		}
		code = cmd.ProcessState.ExitCode()
	}
	log, _ := os.ReadFile(filepath.Join(dir, "calls"))
	return strings.ReplaceAll(string(log), dir, ""), string(b), code, data
}

// pgbackrestInfo is "info --output=json" with one backup for every pair of
// timeline and label, in the shape of pgBackRest 2.50.
func pgbackrestInfo(pairs ...string) string {
	out := `[{"archive":[{"database":{"id":1,"repo-key":1},"id":"16-1","max":"0000000200000002000000FF","min":"000000010000000000000001"}],"backup":[`
	for i := 0; i < len(pairs); i += 2 {
		if i > 0 {
			out += ","
		}
		out += `{"archive":{"start":"` + pairs[i] + `0000000000000004","stop":"` + pairs[i] + `0000000000000004"},"backrest":{"format":5,"version":"2.50"},"database":{"id":1,"repo-key":1},"error":false,"info":{"delta":1,"repository":{"delta":1},"size":1},"label":"` + pairs[i+1] + `","lsn":{"start":"0/4000028","stop":"0/4000100"},"prior":null,"reference":null,"timestamp":{"start":1,"stop":2},"type":"full"}`
	}
	return out + `],"cipher":"none","db":[{"id":1,"repo-key":1,"system-id":7390,"version":"16"}],"name":"main","repo":[{"cipher":"none","key":1,"status":{"code":0,"message":"ok"}}],"status":{"code":0,"lock":{"backup":{"held":false}},"message":"ok"}}]`
}

func mustNode(t *testing.T, c *spec.Cluster, name string) []File {
	t.Helper()
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	return all[name]
}

func TestCloneKeepsAPartialRestore(t *testing.T) {
	const (
		cut     = `manifest; touch $D/big; lasts 7200; echo "ERROR: [039]: unexpected eof"; exit 39`
		away    = `lasts 600; echo "WARN: repo1: [HostConnectError] timeout"; echo "ERROR: [075]: no backup set found to restore"; exit 75`
		down    = `lasts 3000; echo "ERROR: [049]: unable to connect"; exit 49`
		gone    = `lasts 50000; echo "ERROR: [049]: unable to connect"; exit 49`
		none    = `echo "WARN: repo1: [FileMissingError] unable to load info file"; echo "ERROR: [075]: no backup set found to restore"; exit 75`
		full    = `manifest; lasts 7200; echo "ERROR: [064]: unable to write: [28] No space left on device"; exit 64`
		done    = `rm -f $D/backup.manifest; touch $D/PG_VERSION; exit 0`
		again   = " --set=20261222-010101F --force"
		restore = "pgbackrest --stanza=main --delta"
	)
	count := func(calls, s string) int { return strings.Count(calls, s) }
	args := []string{"restore", "--stanza=main", "--delta", "--scope=x", "--role=replica", "--datadir=/d", "--keep_data=True", "--no_leader=True", "--connstring=host=10.0.0.1 port=5432"}
	keep := append([]string{"restore", "--keep-trying"}, args[1:]...)

	// Cut twice: it goes on in the same backup, without reading what it has.
	calls, out, code, data := cloneRun(t, []string{cut, away, cut, done}, "", args...)
	if code != 0 || count(calls, restore) != 4 || count(calls, again) != 3 || count(calls, "sleep") != 3 {
		t.Errorf("cut twice: exit %d\n%s\n%s", code, calls, out)
	}
	if _, err := os.Stat(filepath.Join(data, "big")); err != nil {
		t.Error("the partial restore was removed")
	}
	// Data of an older replica was not checked in this run.
	if calls, out, code, _ := cloneRun(t, []string{cut, done}, "touch $D/PG_VERSION", args...); code != 0 || count(calls, restore) != 2 || count(calls, again) != 0 {
		t.Errorf("old data: exit %d\n%s\n%s", code, calls, out)
	}
	// The backup expired during the cut.
	if calls, out, code, _ := cloneRun(t, []string{cut, `echo "ERROR: [075]: backup set 20261222-010101F is not valid"; exit 75`, cut, done}, "", args...); code != 0 || count(calls, restore) != 4 || count(calls, again) != 1 {
		t.Errorf("expired: exit %d\n%s\n%s", code, calls, out)
	}
	// Half a day without the repository does not throw 2 hours of copy away.
	plan := []string{cut}
	for range 20 {
		plan = append(plan, down)
	}
	if calls, _, code, _ := cloneRun(t, append(plan, done), "", args...); code != 0 {
		t.Errorf("half a day away: exit %d after %d runs", code, count(calls, restore))
	}
	// It gives up after a day.
	if calls, out, code, _ := cloneRun(t, []string{cut, down}, "", args...); code != 49 || !strings.Contains(out, "24 hours") {
		t.Errorf("a day away: exit %d after %d runs", code, count(calls, restore))
	}
	// Nothing copied yet: the base backup gets its turn after 15 minutes.
	calls, out, code, _ = cloneRun(t, []string{away}, "", args...)
	if n := count(calls, restore); code != 75 || n != 2 || !strings.Contains(out, "15 minutes") {
		t.Errorf("away: exit %d after %d runs", code, n)
	}
	// Behind a weak link it does not.
	plan = nil
	for range 30 {
		plan = append(plan, away)
	}
	if calls, _, code, _ := cloneRun(t, append(plan, done), "", keep...); code != 0 || count(calls, restore) != 31 || strings.Contains(calls, "keep-trying") {
		t.Errorf("weak link: exit %d after %d runs", code, count(calls, restore))
	}
	// The repository is gone for good, and a server could give a base backup.
	if calls, out, code, _ := cloneRun(t, []string{down}, "", keep...); code != 49 || !strings.Contains(out, "24 hours") {
		t.Errorf("weak link, no repository: exit %d after %d runs", code, count(calls, restore))
	}
	if _, out, code, _ := cloneRun(t, []string{cut, gone}, "", keep...); code != 49 || !strings.Contains(out, "7 days") {
		t.Errorf("weak link, no repository any more: exit %d\n%s", code, out)
	}
	// Giving up removes what is here, so not while no server answers.
	plan = []string{cut}
	for range 20 {
		plan = append(plan, gone)
	}
	for _, a := range [][]string{args, keep} {
		if calls, out, code, _ := cloneRun(t, append(slices.Clone(plan), "rm $T/no-source; "+gone), "touch $T/no-source", a...); code != 49 || count(calls, restore) != 22 {
			t.Errorf("no source: exit %d after %d runs\n%s", code, count(calls, restore), out)
		}
	}
	// Without a backup nothing waits.
	for _, a := range [][]string{args, keep} {
		if calls, out, code, _ := cloneRun(t, []string{none}, "", a...); code != 75 || count(calls, restore) != 1 || !strings.Contains(out, "no backup to restore") {
			t.Errorf("no backup: exit %d\n%s\n%s", code, calls, out)
		}
	}
	// Errors days apart, with much copied in between, do not add up.
	bad := `echo $(($(cat $T/size 2>/dev/null || echo 0) + 50000000)) > $T/size; manifest; lasts 7200; echo "ERROR: [026]: checksum"; exit 26`
	if calls, _, code, _ := cloneRun(t, []string{bad, bad, bad, bad, done}, "", args...); code != 0 || count(calls, restore) != 5 {
		t.Errorf("rare errors: exit %d\n%s", code, calls)
	}
	// A damaged backup is tried three times.
	if calls, _, code, _ := cloneRun(t, []string{`manifest; lasts 900; echo "ERROR: [026]: checksum"; exit 26`}, "", args...); code != 26 || count(calls, restore) != 3 {
		t.Errorf("damaged: exit %d\n%s", code, calls)
	}
	// A base backup would not fit either.
	plan = nil
	for range 10 {
		plan = append(plan, full)
	}
	if calls, _, code, _ := cloneRun(t, append(plan, done), "", args...); code != 0 {
		t.Errorf("full disk: exit %d\n%s", code, calls)
	}
	// Only directories: pgbackrest refuses them.
	if calls, out, code, _ := cloneRun(t, []string{`[ -z "$(ls -A $D)" ] || { echo "ERROR: [040]: not empty"; exit 40; }; touch $D/PG_VERSION`}, "mkdir -p $D/base/1", args...); code != 0 || count(calls, restore) != 2 {
		t.Errorf("directories only: exit %d\n%s\n%s", code, calls, out)
	}
}

// The archive of a site that was a DR site for a time, or was replaced, has a
// hole in its history or another history under the same timeline numbers.
func TestCloneTakesOnlyABackupOfTheSameHistory(t *testing.T) {
	const (
		done = `touch $D/PG_VERSION; exit 0`
		h2   = "1\\t0/5000000\\tx"
		h2b  = "1\\t0/6000000\\tx"
		h3   = h2 + "\\n\\n2\\t0/7000000\\tx"
	)
	args := []string{"restore", "--stanza=main", "--delta", "--connstring=host=10.0.0.1 port=5432"}
	info := func(pairs ...string) string { return "cat > $T/info <<'E'\n" + pgbackrestInfo(pairs...) + "\nE\n" }
	file := func(name, h string) string { return "printf '" + h + "' > $T/" + name + "\n" }
	two := info("00000001", "20261222-010101F", "00000002", "20261223-010101F_20261223-020202I")
	for _, x := range []struct {
		why, prepare string
		args         []string
		want         string // the backup, or "" for a base backup
	}{
		{"never promoted", "", args, "20261222-010101F"},
		{"backup from the present timeline", "echo 2 > $T/tl\n" + two + file("00000002.history", h2) + file("source.history", h2), args, "20261223-010101F_20261223-020202I"},
		{"the source is on an older one", two, args, "20261222-010101F"},
		{"the same number, another position", "echo 2 > $T/tl\n" + two + file("00000002.history", h2b) + file("source.history", h2), args, ""},
		{"no history in the archive", "echo 2 > $T/tl\n" + two + file("source.history", h2), args, ""},
		{"no DR site, a failover after the backup", "echo 3 > $T/tl\n" + two + file("00000002.history", h2) + file("source.history", h3), args, "20261223-010101F_20261223-020202I"},
		{"a DR site, a role change after the backup", "sed -i 's/^STRICT=.*/STRICT=1/' $T/clone.sh; echo 3 > $T/tl\n" + two + file("00000002.history", h2) + file("source.history", h3), args, ""},
		{"nobody to ask", two + "echo 00000002.history > $T/ls", args[:3], "20261223-010101F_20261223-020202I"},
		{"nobody to ask, a later timeline", two + "printf '00000002.history\\n00000003.history\\n' > $T/ls", args[:3], ""},
	} {
		calls, out, code, _ := cloneRun(t, []string{done}, x.prepare, x.args...)
		if x.want == "" && (code != 75 || strings.Contains(calls, " restore")) || x.want != "" && (code != 0 || !strings.Contains(calls, "--set="+x.want+" --repo=1 ")) {
			t.Errorf("%s: exit %d\n%s\n%s", x.why, code, calls, out)
		}
	}
	// A source or a repository that does not answer is waited for.
	if calls, out, code, _ := cloneRun(t, []string{done}, "rm $T/tl", args...); code != 49 || strings.Contains(calls, " restore") || !strings.Contains(out, "15 minutes") {
		t.Errorf("no source: exit %d\n%s\n%s", code, calls, out)
	}
}

// A cancelled restore must not go on writing beside the next one.
func TestCloneStopsWithItsChild(t *testing.T) {
	dir := t.TempDir()
	c := example(t)
	script := find(mustNode(t, c, "pg-node1"), cloneScriptHost).Content
	for p, s := range map[string]string{
		"clone.sh":   string(script),
		"pgbackrest": "#!/bin/sh\ncase \"$*\" in *info) cat " + dir + "/info; exit ;; *repo-ls*) exit ;; esac\necho $$ > " + dir + "/pid\nexec sleep 60\n",
		"info":       pgbackrestInfo("00000001", "20261222-010101F"),
	} {
		if err := os.WriteFile(filepath.Join(dir, p), []byte(s), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("sh", filepath.Join(dir, "clone.sh"), "restore", "--stanza=main")
	cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"), "PGFORGE_DATA="+dir+"/data", "PGFORGE_WAL="+dir+"/wal")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var pid string
	for i := 0; pid == "" && i < 100; i++ {
		b, _ := os.ReadFile(filepath.Join(dir, "pid"))
		pid = strings.TrimSpace(string(b))
		time.Sleep(50 * time.Millisecond)
	}
	if pid == "" {
		t.Fatal("pgbackrest did not start")
	}
	_ = cmd.Process.Signal(os.Interrupt)
	_ = cmd.Wait()
	if err := exec.Command("kill", "-0", pid).Run(); err == nil {
		_ = exec.Command("kill", pid).Run()
		t.Fatal("pgbackrest outlived the script")
	}
	if code := cmd.ProcessState.ExitCode(); code != 143 {
		t.Fatalf("exit %d", code)
	}
}
