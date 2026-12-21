package agent

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestRepo2BucketLive creates repo2's bucket on a real MinIO. Skipped unless
// PGFORGE_IT_MINIO=host:port is set, with PGFORGE_IT_MINIO_CA (the CA of
// MinIO's certificate), PGFORGE_IT_MINIO_KEY and PGFORGE_IT_MINIO_SECRET.
func TestRepo2BucketLive(t *testing.T) {
	ep := os.Getenv("PGFORGE_IT_MINIO")
	if ep == "" {
		t.Skip("set PGFORGE_IT_MINIO=host:port with a running MinIO")
	}
	host, port, _ := strings.Cut(ep, ":")
	p, _ := strconv.Atoi(port)
	bucket := "pgforge-it-" + strconv.FormatInt(time.Now().Unix(), 10)
	r := &S3Repo{Host: host, Port: p, Region: "us-east-1", Bucket: bucket, URIStyle: "path",
		Key: os.Getenv("PGFORGE_IT_MINIO_KEY"), Secret: os.Getenv("PGFORGE_IT_MINIO_SECRET"), CAFile: os.Getenv("PGFORGE_IT_MINIO_CA")}
	ctx := context.Background()
	out, err := r.EnsureBucket(ctx, 30*time.Second)
	if err != nil || !strings.HasSuffix(out, "created") {
		t.Fatalf("%q %v", out, err)
	}
	if out, err = r.EnsureBucket(ctx, time.Second); err != nil || !strings.HasSuffix(out, "exists") {
		t.Fatalf("%q %v", out, err)
	}
	bad := *r
	bad.Secret = "wrong-secret"
	if _, err := bad.EnsureBucket(ctx, time.Second); err == nil {
		t.Fatal("wrong secret accepted")
	}
}
