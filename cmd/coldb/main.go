// coldb runs the database server.
//
//	coldb -dir /var/lib/coldb
//	coldb -dir /var/lib/coldb -s3-bucket my-backups -s3-region ap-south-1
//
// Queries are served from local disk under -dir. With -s3-bucket every
// write also goes to S3 first, and a node with an empty disk refills itself
// from there. S3 credentials come from the AWS SDK's default chain.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"coldb/objstore"
	"coldb/objstore/s3store"
	"coldb/server"
)

const (
	readHeaderTimeout = 10 * time.Second
	shutdownTimeout   = 30 * time.Second
)

func main() {
	if err := run(); err != nil {
		slog.Error("coldb", "error", err)
		os.Exit(1)
	}
}

func run() error {
	dir := flag.String("dir", "", "data directory (required)")
	listen := flag.String("listen", "127.0.0.1:8080", "address to serve on; must be a loopback address")
	window := flag.Duration("window", 10*time.Second, "write window: how long rows are buffered before a commit")
	cacheMB := flag.Int64("cache-mb", 1024, "memory for decoded columns, in MB")
	compactEvery := flag.Duration("compact-every", time.Minute, "pause between compaction passes")
	maxRows := flag.Int("max-result-rows", 1_000_000, "most rows or groups one query may return")
	queryTimeout := flag.Duration("query-timeout", 30*time.Second, "longest a query may run")
	bucket := flag.String("s3-bucket", "", "S3 bucket for the backup copy (empty: local disk only)")
	region := flag.String("s3-region", "", "S3 region")
	endpoint := flag.String("s3-endpoint", "", "endpoint of an S3-compatible server (empty: AWS)")
	prefix := flag.String("s3-prefix", "", "key prefix inside the bucket")
	pathStyle := flag.Bool("s3-path-style", false, "address the bucket in the URL path (S3-compatible servers)")
	flag.Parse()

	if *dir == "" {
		return errors.New("-dir is required")
	}
	// There is no authentication, so the server must not be reachable from
	// other machines.
	host, _, err := net.SplitHostPort(*listen)
	if err != nil {
		return fmt.Errorf("-listen: %w", err)
	}
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return fmt.Errorf("-listen %s: coldb has no authentication and only serves on a loopback address", *listen)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	local, err := objstore.NewFS(filepath.Join(*dir, "data"))
	if err != nil {
		return fmt.Errorf("open data directory: %w", err)
	}
	var store objstore.Store = local
	if *bucket != "" {
		backup, err := s3store.New(ctx, s3store.Config{
			Bucket: *bucket, Region: *region, Endpoint: *endpoint, Prefix: *prefix, PathStyle: *pathStyle,
		})
		if err != nil {
			return fmt.Errorf("open S3 backup: %w", err)
		}
		store = &objstore.Tiered{Local: local, Backup: backup}
	}

	srv, err := server.Open(ctx, store, server.Options{
		Window:        *window,
		WALDir:        filepath.Join(*dir, "wal"),
		CacheBytes:    *cacheMB << 20,
		CompactEvery:  *compactEvery,
		MaxResultRows: *maxRows,
		QueryTimeout:  *queryTimeout,
	})
	if err != nil {
		return err
	}
	go srv.RunCompaction(ctx)

	httpServer := &http.Server{Addr: *listen, Handler: srv.Handler(), ReadHeaderTimeout: readHeaderTimeout}
	serveErr := make(chan error, 1)
	go func() { serveErr <- httpServer.ListenAndServe() }()
	slog.Info("coldb serving", "listen", *listen, "dir", *dir, "s3_backup", *bucket != "")

	var errs []error
	select {
	case err := <-serveErr:
		errs = append(errs, err) // the listener failed, for example the port is taken
	case <-ctx.Done():
	}
	// Shut down on a fresh context: the one above is already cancelled.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	errs = append(errs, httpServer.Shutdown(shutdownCtx), srv.Close(shutdownCtx))
	return errors.Join(errs...)
}
