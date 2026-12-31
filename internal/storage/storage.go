package storage

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/gatuno/scraper/internal/obs"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

type S3Client struct {
	client         *minio.Client
	checkedBuckets sync.Map
}

func NewS3Client(endpoint, accessKey, secretKey, region string, useSSL bool) (*S3Client, error) {
	minioClient, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(accessKey, secretKey, ""),
		Secure: useSSL,
		Region: region,
	})
	if err != nil {
		return nil, err
	}
	return &S3Client{client: minioClient}, nil
}

func (s *S3Client) EnsureBucket(ctx context.Context, bucketName string) error {
	if _, ok := s.checkedBuckets.Load(bucketName); ok {
		return nil
	}

	exists, err := s.client.BucketExists(ctx, bucketName)
	if err != nil {
		return fmt.Errorf("failed to check bucket existence: %w", err)
	}

	if !exists {
		err = s.client.MakeBucket(ctx, bucketName, minio.MakeBucketOptions{})
		// Another upload can create it between the check and this call.
		if err != nil && minio.ToErrorResponse(err).Code != minio.BucketAlreadyOwnedByYou {
			return fmt.Errorf("failed to create bucket: %w", err)
		}
	}

	s.checkedBuckets.Store(bucketName, true)
	return nil
}

// imageContentType never returns a type that a browser would run, since the
// data comes from the scraped site.
func imageContentType(data []byte) string {
	if detected := http.DetectContentType(data); strings.HasPrefix(detected, "image/") {
		return detected
	}
	// net/http does not know AVIF, which many sites serve.
	if len(data) >= 12 && (string(data[4:12]) == "ftypavif" || string(data[4:12]) == "ftypavis") {
		return "image/avif"
	}
	return "application/octet-stream"
}

func (s *S3Client) Upload(ctx context.Context, bucketName, objectName string, data []byte) (string, error) {
	if err := s.EnsureBucket(ctx, bucketName); err != nil {
		return "", err
	}

	reader := bytes.NewReader(data)
	_, err := s.client.PutObject(ctx, bucketName, objectName, reader, int64(len(data)), minio.PutObjectOptions{
		ContentType: imageContentType(data),
	})
	if err != nil {
		return "", fmt.Errorf("failed to upload object: %w", err)
	}

	obs.From(ctx).Debug("successfully uploaded to s3", "bucket", bucketName, "object", objectName)
	return fmt.Sprintf("%s/%s", bucketName, objectName), nil
}
