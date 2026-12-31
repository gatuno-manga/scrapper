package storage

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestS3Client_UploadSetsTheContentTypeOfTheImage(t *testing.T) {
	tests := []struct {
		name string
		data string
		want string
	}{
		{"jpeg", "\xff\xd8\xff\xe0", "image/jpeg"},
		{"png", "\x89PNG\r\n\x1a\n", "image/png"},
		{"webp", "RIFF\x00\x00\x00\x00WEBPVP8 ", "image/webp"},
		{"avif", "\x00\x00\x00\x20ftypavif\x00\x00\x00\x00", "image/avif"},
		// A site can answer 200 with a page. The bucket must not serve it as one.
		{"html", "<html><script>alert(1)</script>", "application/octet-stream"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got string
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					got = r.Header.Get("Content-Type")
				}
			}))
			defer ts.Close()
			client, err := NewS3Client(strings.TrimPrefix(ts.URL, "http://"), "key", "secret", "us-east-1", false)
			if err != nil {
				t.Fatalf("NewS3Client: %v", err)
			}

			if _, err := client.Upload(context.Background(), "books", "a.jpg", []byte(tt.data)); err != nil {
				t.Fatalf("Upload: %v", err)
			}

			if got != tt.want {
				t.Errorf("Content-Type = %q, want %q", got, tt.want)
			}
		})
	}
}

// The uploads of a job run at the same time, so the first ones all find that
// the bucket is missing.
func TestS3Client_ConcurrentUploadsCreateTheBucket(t *testing.T) {
	const uploads = 4
	var checks sync.WaitGroup
	checks.Add(uploads)
	var created atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bucketRequest := strings.Trim(r.URL.Path, "/") == "books"
		switch {
		case r.Method == http.MethodHead:
			checks.Done()
			checks.Wait()
			w.WriteHeader(http.StatusNotFound)
		case bucketRequest && created.Swap(true):
			w.WriteHeader(http.StatusConflict)
			fmt.Fprint(w, `<Error><Code>BucketAlreadyOwnedByYou</Code></Error>`)
		}
	}))
	defer ts.Close()
	client, err := NewS3Client(strings.TrimPrefix(ts.URL, "http://"), "key", "secret", "us-east-1", false)
	if err != nil {
		t.Fatalf("NewS3Client: %v", err)
	}

	errs := make(chan error, uploads)
	for i := range uploads {
		go func() {
			_, err := client.Upload(context.Background(), "books", fmt.Sprintf("%d.jpg", i), []byte("image"))
			errs <- err
		}()
	}
	for range uploads {
		if err := <-errs; err != nil {
			t.Errorf("Upload: %v", err)
		}
	}
}
