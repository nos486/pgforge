package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// EtcdMember is one entry of the etcd member list.
type EtcdMember struct {
	ID         EtcdID   `json:"ID"`
	Name       string   `json:"name"`
	PeerURLs   []string `json:"peerURLs"`
	ClientURLs []string `json:"clientURLs,omitempty"`
	IsLearner  bool     `json:"isLearner,omitempty"`
}

// EtcdID is an etcd member id. The JSON gateway writes uint64 values as strings.
type EtcdID uint64

// UnmarshalJSON accepts a JSON string or number.
func (id *EtcdID) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if s == "" || s == "null" {
		*id = 0
		return nil
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return fmt.Errorf("etcd member id %s: %w", b, err)
	}
	*id = EtcdID(n)
	return nil
}

// MarshalJSON writes the id as a string, the way the gateway expects uint64.
func (id EtcdID) MarshalJSON() ([]byte, error) {
	return []byte(`"` + strconv.FormatUint(uint64(id), 10) + `"`), nil
}

// String prints the id in hex, like etcdctl.
func (id EtcdID) String() string { return strconv.FormatUint(uint64(id), 16) }

// EtcdAPI changes etcd membership (plan §11.12). endpoint is a member's
// client URL, e.g. https://10.10.0.11:2379. *EtcdHTTP implements it.
type EtcdAPI interface {
	Members(ctx context.Context, endpoint string) ([]EtcdMember, error)
	AddLearner(ctx context.Context, endpoint, peerURL string) (EtcdMember, error)
	Promote(ctx context.Context, endpoint string, id EtcdID) error
	Remove(ctx context.Context, endpoint string, id EtcdID) error
}

// EtcdHTTP talks to etcd's v3 JSON gateway with the controller certificate.
type EtcdHTTP struct{ Client *http.Client }

func (e EtcdHTTP) post(ctx context.Context, url string, in, out any) error {
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		var ge struct {
			Error   string `json:"error"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(body, &ge)
		msg := ge.Message
		if msg == "" {
			msg = ge.Error
		}
		if msg == "" {
			msg = strings.TrimSpace(string(body))
		}
		return fmt.Errorf("etcd %s: %s: %s", url, resp.Status, msg)
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(body, out)
}

// Members lists the cluster members.
func (e EtcdHTTP) Members(ctx context.Context, endpoint string) ([]EtcdMember, error) {
	var out struct {
		Members []EtcdMember `json:"members"`
	}
	return out.Members, e.post(ctx, endpoint+"/v3/cluster/member/list", map[string]any{"linearizable": true}, &out)
}

// AddLearner adds a non-voting member with the peer URL.
func (e EtcdHTTP) AddLearner(ctx context.Context, endpoint, peerURL string) (EtcdMember, error) {
	var out struct {
		Member EtcdMember `json:"member"`
	}
	err := e.post(ctx, endpoint+"/v3/cluster/member/add", map[string]any{"peerURLs": []string{peerURL}, "isLearner": true}, &out)
	return out.Member, err
}

// Promote makes a learner that has caught up a voting member.
func (e EtcdHTTP) Promote(ctx context.Context, endpoint string, id EtcdID) error {
	return e.post(ctx, endpoint+"/v3/cluster/member/promote", map[string]any{"ID": id}, nil)
}

// Remove removes a member.
func (e EtcdHTTP) Remove(ctx context.Context, endpoint string, id EtcdID) error {
	return e.post(ctx, endpoint+"/v3/cluster/member/remove", map[string]any{"ID": id}, nil)
}
