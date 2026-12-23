package agent

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// pgbackrestConfPath is the pgBackRest configuration in the directory of an
// instance. The container sees that config directory as /etc/pgbackrest.
const pgbackrestConfPath = "config/pgbackrest.conf"

// S3Repo is what the agent needs to reach repo2 (read from pgbackrest.conf,
// so the credentials have one source).
type S3Repo struct {
	Host, Region, Bucket, URIStyle, Key, Secret, Path string
	Port                                              int
	// CAFile is the CA bundle on this host ("" means the system roots).
	CAFile string
}

// readRepo2 parses the repo2-* options of the [global] section.
func readRepo2(root, dir string) (*S3Repo, error) {
	f, err := os.Open(path.Join(root, dir, pgbackrestConfPath))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	opts := map[string]string{}
	section := ""
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		switch {
		case line == "" || strings.HasPrefix(line, ";") || strings.HasPrefix(line, "#"):
		case strings.HasPrefix(line, "["):
			section = strings.Trim(line, "[]")
		case section == "global":
			if k, v, ok := strings.Cut(line, "="); ok && strings.HasPrefix(k, "repo2-") {
				opts[strings.TrimSpace(k)] = strings.TrimSpace(v)
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if opts["repo2-type"] != "s3" {
		return nil, ErrNoRepo2
	}
	r := &S3Repo{Host: opts["repo2-s3-endpoint"], Region: opts["repo2-s3-region"], Bucket: opts["repo2-s3-bucket"],
		URIStyle: opts["repo2-s3-uri-style"], Key: opts["repo2-s3-key"], Secret: opts["repo2-s3-key-secret"], Path: opts["repo2-path"], Port: 443}
	if p := opts["repo2-storage-port"]; p != "" {
		if r.Port, err = strconv.Atoi(p); err != nil {
			return nil, fmt.Errorf("repo2-storage-port: %w", err)
		}
	}
	if ca := opts["repo2-storage-ca-file"]; ca != "" {
		// /etc/pgbackrest inside the container is the config directory here.
		r.CAFile = path.Join(root, dir, "config", strings.TrimPrefix(ca, "/etc/pgbackrest"))
	}
	if r.Host == "" || r.Bucket == "" || r.Key == "" || r.Secret == "" {
		return nil, errors.New("pgbackrest.conf: repo2 needs repo2-s3-endpoint, -bucket, -key and -key-secret")
	}
	if r.Region == "" {
		r.Region = "us-east-1"
	}
	return r, nil
}

// client returns an HTTPS client that trusts r.CAFile (or the system roots).
func (r *S3Repo) client() (*http.Client, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if r.CAFile != "" {
		pem, err := os.ReadFile(r.CAFile)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s holds no certificate", r.CAFile)
		}
		cfg.RootCAs = pool
	}
	return &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg, Proxy: nil}}, nil
}

// bucketURL is the bucket's URL in the repository's URI style.
func (r *S3Repo) bucketURL() (host, urlPath string) {
	hp := net.JoinHostPort(r.Host, strconv.Itoa(r.Port))
	if r.Port == 443 {
		hp = r.Host
	}
	if r.URIStyle == "host" {
		return r.Bucket + "." + hp, "/"
	}
	return hp, "/" + r.Bucket
}

// do sends a signed request without a body (AWS Signature Version 4).
func (r *S3Repo) do(ctx context.Context, c *http.Client, method string, body []byte, now time.Time) (int, string, error) {
	host, p := r.bucketURL()
	req, err := http.NewRequestWithContext(ctx, method, "https://"+host+p, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	signS3(req, body, r.Region, r.Key, r.Secret, now)
	resp, err := c.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return resp.StatusCode, strings.TrimSpace(string(b)), nil
}

// signS3 adds the SigV4 headers for the S3 service.
func signS3(req *http.Request, body []byte, region, key, secret string, now time.Time) {
	now = now.UTC()
	amzDate, day := now.Format("20060102T150405Z"), now.Format("20060102")
	sum := sha256.Sum256(body)
	payload := hex.EncodeToString(sum[:])
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payload)
	host := req.URL.Host
	hdr := map[string]string{"host": host, "x-amz-content-sha256": payload, "x-amz-date": amzDate}
	names := make([]string, 0, len(hdr))
	for k := range hdr {
		names = append(names, k)
	}
	sort.Strings(names)
	var canonHdr strings.Builder
	for _, k := range names {
		canonHdr.WriteString(k + ":" + hdr[k] + "\n")
	}
	signed := strings.Join(names, ";")
	uri := req.URL.EscapedPath()
	if uri == "" {
		uri = "/"
	}
	canon := strings.Join([]string{req.Method, uri, req.URL.RawQuery, canonHdr.String(), signed, payload}, "\n")
	scope := day + "/" + region + "/s3/aws4_request"
	h := sha256.Sum256([]byte(canon))
	toSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(h[:])
	mac := func(k []byte, s string) []byte {
		m := hmac.New(sha256.New, k)
		m.Write([]byte(s))
		return m.Sum(nil)
	}
	k := mac(mac(mac(mac([]byte("AWS4"+secret), day), region), "s3"), "aws4_request")
	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		key, scope, signed, hex.EncodeToString(mac(k, toSign))))
}

// repo2InitWait is how long repo2Init waits for the S3 API to answer
// (MinIO may still be starting). A variable for tests.
var repo2InitWait = 2 * time.Minute

// repo2Init makes sure repo2's bucket exists: HEAD it, create it on 404.
// An external store that does not let these credentials create buckets
// needs the bucket made by its owner.
func (b *Backup) repo2Init(ctx context.Context) (string, error) {
	r, err := readRepo2(b.Root, b.dir())
	if err != nil {
		return "", err
	}
	return r.EnsureBucket(ctx, repo2InitWait)
}

// EnsureBucket creates the bucket when it does not exist, retrying
// connection errors until wait passes.
func (r *S3Repo) EnsureBucket(ctx context.Context, wait time.Duration) (string, error) {
	c, err := r.client()
	if err != nil {
		return "", err
	}
	deadline := time.Now().Add(wait)
	var code int
	var msg string
	for {
		code, msg, err = r.do(ctx, c, http.MethodHead, nil, time.Now())
		if err == nil || time.Now().After(deadline) {
			break
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}
	where := fmt.Sprintf("bucket %s on %s:%d", r.Bucket, r.Host, r.Port)
	switch {
	case err != nil:
		return "", fmt.Errorf("%s: %w", where, err)
	case code == http.StatusOK:
		return where + " exists", nil
	case code != http.StatusNotFound:
		return "", fmt.Errorf("%s: HTTP %d (check the credentials and that the bucket belongs to them)", where, code)
	}
	var body []byte
	if r.Region != "us-east-1" {
		body = []byte(`<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>` + r.Region + `</LocationConstraint></CreateBucketConfiguration>`)
	}
	code, msg, err = r.do(ctx, c, http.MethodPut, body, time.Now())
	switch {
	case err != nil:
		return "", fmt.Errorf("create %s: %w", where, err)
	case code == http.StatusOK:
		return where + " created", nil
	case code == http.StatusConflict && strings.Contains(msg, "BucketAlreadyOwnedByYou"):
		return where + " exists", nil
	}
	return "", fmt.Errorf("create %s: HTTP %d: %s", where, code, tail(msg, 300))
}

// ---- repo2 WAL listing for the PITR pre-check --------------------------------

// repoLsEntry is one entry of `pgbackrest repo-ls --output=json`.
type repoLsEntry struct {
	Type string `json:"type"`
	Size int64  `json:"size"`
	Time int64  `json:"time"`
}

var repoLsArchiveIDRE = regexp.MustCompile(`^[0-9]+-[0-9]+$`)

// remoteWAL remembers the WAL directories of a repository that is not on this
// host. Three weeks of a busy database are 100,000 files and more; asking for
// all of them takes many minutes over a poor link, and the older directories
// do not change.
type remoteWAL struct {
	mu   sync.Mutex
	full time.Time // when everything was asked
	dirs map[string]remoteWALDir
}

type remoteWALDir struct {
	segs   []walSeg
	closed bool // no segment arrives there any more
}

const (
	// remoteWALAgain is when everything is asked again, for files that somebody
	// removed by hand.
	remoteWALAgain = 24 * time.Hour
	// remoteWALOpen is how long a segment may arrive after the last one of its directory.
	remoteWALOpen = time.Hour
	// remoteWALAsks is how many directories are asked one by one.
	remoteWALAsks = 12
)

// listWALRemote lists an archive id of a repository that is not on this
// host's disk (repo2) with `pgbackrest repo-ls`, in the format listWAL uses.
func (p *PITR) listWALRemote(ctx context.Context, repo int, stanza, archiveID string) ([]walSeg, []historyFile, error) {
	if !stanzaRE.MatchString(stanza) || !repoLsArchiveIDRE.MatchString(archiveID) {
		return nil, nil, fmt.Errorf("invalid stanza %q or archive id %q", stanza, archiveID)
	}
	key := strconv.Itoa(repo) + "/" + stanza + "/" + archiveID
	p.B.mu.Lock()
	c := p.B.remoteWAL[key]
	if c == nil {
		if p.B.remoteWAL == nil {
			p.B.remoteWAL = map[string]*remoteWAL{}
		}
		c = &remoteWAL{}
		p.B.remoteWAL[key] = c
	}
	p.B.mu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.list(time.Now(), func(dir string) (map[string]repoLsEntry, error) {
		args := []string{"--repo=" + strconv.Itoa(repo), "--output=json"}
		at := "archive/" + stanza + "/" + archiveID
		switch dir {
		case "":
		case "*":
			args = append(args, "--recurse")
		default:
			at += "/" + dir
		}
		out, err := p.B.X.Exec(ctx, "docker", p.B.pgbackrest(append(args, "repo-ls", at)...)...)
		if err != nil {
			return nil, err
		}
		return parseRepoLs(out)
	})
}

// list returns the segments and history files. ask lists one directory, the
// top for "", or everything below it for "*".
func (c *remoteWAL) list(now time.Time, ask func(dir string) (map[string]repoLsEntry, error)) ([]walSeg, []historyFile, error) {
	var top map[string]repoLsEntry
	var open []string
	if c.dirs != nil && now.Sub(c.full) < remoteWALAgain {
		var err error
		if top, err = ask(""); err != nil {
			return nil, nil, err
		}
		for name, e := range top {
			if e.Type != "file" && walDirRE.MatchString(name) && !c.dirs[name].closed {
				open = append(open, name)
			}
		}
	}
	if top == nil || len(open) > remoteWALAsks {
		var err error
		if top, err = ask("*"); err != nil {
			return nil, nil, err
		}
		c.dirs, c.full = map[string]remoteWALDir{}, now
		for dir, segs := range remoteSegs(top, "") {
			c.dirs[dir] = remoteWALDir{segs: segs}
		}
	} else {
		for name := range c.dirs {
			if _, ok := top[name]; !ok {
				delete(c.dirs, name) // expired
			}
		}
		for _, name := range open {
			l, err := ask(name)
			if err != nil {
				return nil, nil, err
			}
			c.dirs[name] = remoteWALDir{segs: remoteSegs(l, name)[name]}
		}
	}
	newest := map[string]string{} // timeline -> its last directory
	for name := range c.dirs {
		newest[name[:8]] = max(newest[name[:8]], name)
	}
	var segs []walSeg
	for name, d := range c.dirs {
		if !d.closed && name != newest[name[:8]] && len(d.segs) > 0 {
			last := slices.MaxFunc(d.segs, func(a, b walSeg) int { return a.mtime.Compare(b.mtime) })
			d.closed = now.Sub(last.mtime) > remoteWALOpen
			c.dirs[name] = d
		}
		segs = append(segs, d.segs...)
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].index < segs[j].index })
	var timelines []historyFile
	for name, e := range top {
		if tl, ok := strings.CutSuffix(name, ".history"); ok && e.Type == "file" && !strings.Contains(name, "/") {
			timelines = append(timelines, historyFile{tl, time.Unix(e.Time, 0).UTC()})
		}
	}
	return segs, timelines, nil
}

var walDirRE = regexp.MustCompile(`^[0-9A-F]{16}$`)

func parseRepoLs(raw string) (map[string]repoLsEntry, error) {
	var ents map[string]repoLsEntry
	if err := json.Unmarshal([]byte(strings.TrimSpace(raw)), &ents); err != nil {
		return nil, fmt.Errorf("pgbackrest repo-ls: %w", err)
	}
	return ents, nil
}

// remoteSegs sorts the segments by their directory. in is the directory that
// was listed, "" for a list of everything.
func remoteSegs(ents map[string]repoLsEntry, in string) map[string][]walSeg {
	out := map[string][]walSeg{}
	for name, e := range ents {
		if in != "" {
			name = in + "/" + name
		}
		dir, base, ok := strings.Cut(name, "/")
		if e.Type != "file" || !ok || !walDirRE.MatchString(dir) {
			continue
		}
		m := walFileRE.FindStringSubmatch(base)
		if m == nil {
			continue
		}
		if tl, idx, ok := parseSegName(m[1] + m[2] + m[3]); ok {
			out[dir] = append(out[dir], walSeg{tl: tl, index: idx, mtime: time.Unix(e.Time, 0).UTC(), size: e.Size})
		}
	}
	return out
}
