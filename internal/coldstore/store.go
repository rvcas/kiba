// Package coldstore provides a unified object storage abstraction (AWS S3, GCS S3-interop,
// Cloudflare R2, MinIO, and local filesystem) plus a localhost HTTP/1.1 byte-range bridge
// so Kiba's zero-dependency Odin storage shards can offload and selectively range-read
// immutable .kseg segments over plain loopback HTTP.
package coldstore

import (
	"context"
	"errors"
	"io"
)

// ErrNotFound is returned when a requested object key does not exist in the store.
var ErrNotFound = errors.New("coldstore: object not found")

// Store defines the minimal object operations required by Kiba cold tiering.
// GetRange uses inclusive byte offsets [start, end]; when end < 0 it reads through EOF.
type Store interface {
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	GetRange(ctx context.Context, key string, start, end int64) (rc io.ReadCloser, totalSize int64, err error)
	Head(ctx context.Context, key string) (size int64, err error)
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix string) ([]string, error)
}
