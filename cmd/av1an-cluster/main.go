package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"av1an-cluster/internal/config"
	"av1an-cluster/internal/events"
	"av1an-cluster/internal/hooks"
	"av1an-cluster/internal/server"
	"av1an-cluster/internal/store"
	"av1an-cluster/internal/worker"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "server":
		err = runServer(os.Args[2:])
	case "worker":
		err = runWorker(os.Args[2:])
	case "audio-batch":
		err = runAudioBatch(os.Args[2:])
	case "notify-test":
		err = runNotifyTest(os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand: %s\n", os.Args[1])
		usage()
		os.Exit(2)
	}

	if err != nil {
		log.Fatalf("error: %v", err)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `Usage: av1an-cluster <subcommand> [flags]

Subcommands:
  server       Run the cluster orchestrator HTTP server and embedded WebUI
  worker       Run an encoding worker node (http or local-mount transport)
  audio-batch  Batch-convert legacy audio files (e.g. MP3) to Opus via ffmpeg
  notify-test  Send a synthetic hook event to test configured notifiers`)
}

func runServer(args []string) error {
	fsFlags := flag.NewFlagSet("server", flag.ContinueOnError)
	cfgPath := fsFlags.String("config", "", "Path to JSON config file")
	listenAddr := fsFlags.String("listen", "", "Override server listen address")
	dbPath := fsFlags.String("db", "", "Override SQLite database path")
	dryRun := fsFlags.Bool("dry-run", false, "Enable dry-run mode (skip file swaps)")
	if err := fsFlags.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if *listenAddr != "" {
		cfg.Server.ListenAddr = *listenAddr
	}
	if *dbPath != "" {
		cfg.Server.DBPath = *dbPath
	}
	if *dryRun {
		cfg.Server.DryRun = true
	}

	var st store.Store
	switch strings.ToLower(cfg.Server.DBDriver) {
	case "postgres", "postgresql", "pgx":
		st, err = store.OpenPostgres(cfg.Server.PostgresDSN)
		if err != nil {
			return fmt.Errorf("open postgres store: %w", err)
		}
	case "", "sqlite":
		if dir := filepath.Dir(cfg.Server.DBPath); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return fmt.Errorf("create db dir: %w", err)
			}
		}
		st, err = store.OpenSQLite(cfg.Server.DBPath)
		if err != nil {
			return fmt.Errorf("open sqlite store: %w", err)
		}
	default:
		return fmt.Errorf("unsupported db_driver %q (use sqlite or postgres)", cfg.Server.DBDriver)
	}
	defer func() { _ = st.Close() }()

	srv := server.New(cfg, st, nil, nil)
	if cfg.Server.EventBusURL != "" {
		bus, err := events.NewRedisBus(cfg.Server.EventBusURL, cfg.Server.EventBusChannel)
		if err != nil {
			return fmt.Errorf("init valkey/redis event bus: %w", err)
		}
		defer func() { _ = bus.Close() }()
		srv.SetEventBus(bus)
	}
	httpSrv := &http.Server{
		Addr:              cfg.Server.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 15 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Printf("av1an-cluster server listening on %s (db=%s, dry_run=%v)", cfg.Server.ListenAddr, cfg.Server.DBPath, cfg.Server.DryRun)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		log.Printf("shutting down server...")
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return httpSrv.Shutdown(shutCtx)
	case err := <-errCh:
		return err
	}
}

func runWorker(args []string) error {
	fsFlags := flag.NewFlagSet("worker", flag.ContinueOnError)
	cfgPath := fsFlags.String("config", "", "Path to JSON config file")
	serverURL := fsFlags.String("server", "", "Override server URL")
	nodeID := fsFlags.String("node-id", "", "Override worker node ID")
	transportMode := fsFlags.String("transport", "", "Override transport mode (http or local-mount)")
	scratchDir := fsFlags.String("scratch", "", "Override scratch directory")
	once := fsFlags.Bool("once", false, "Process at most one job and exit")
	if err := fsFlags.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if *serverURL != "" {
		cfg.Worker.ServerURL = *serverURL
	}
	if *nodeID != "" {
		cfg.Worker.NodeID = *nodeID
	}
	if *transportMode != "" {
		cfg.Worker.Transport = *transportMode
	}
	if *scratchDir != "" {
		cfg.Worker.ScratchDir = *scratchDir
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	w := worker.New(cfg.Worker, nil, nil, nil)
	if *once {
		if err := w.Register(ctx); err != nil {
			log.Printf("worker register warning: %v", err)
		}
		worked, err := w.RunOnce(ctx)
		if err != nil {
			return err
		}
		log.Printf("worker %s finished (worked=%v)", cfg.Worker.NodeID, worked)
		return nil
	}

	log.Printf("av1an-cluster worker %s starting (server=%s, transport=%s, max_concurrent=%d)",
		cfg.Worker.NodeID, cfg.Worker.ServerURL, cfg.Worker.Transport, max(1, cfg.Worker.MaxConcurrent))

	concurrency := cfg.Worker.MaxConcurrent
	if concurrency <= 1 {
		err = w.Run(ctx)
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}

	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = w.Run(ctx)
		}()
	}
	wg.Wait()
	return nil
}

func runAudioBatch(args []string) error {
	fsFlags := flag.NewFlagSet("audio-batch", flag.ContinueOnError)
	dir := fsFlags.String("dir", "", "Directory containing audio files to convert (required)")
	extsFlag := fsFlags.String("exts", ".mp3", "Comma-separated source audio extensions")
	bitrate := fsFlags.String("bitrate", "128k", "Target Opus bitrate")
	ffmpegBin := fsFlags.String("ffmpeg", "ffmpeg", "Path to ffmpeg binary")
	deleteOrig := fsFlags.Bool("delete-original", false, "Delete original source file after verified conversion")
	dryRun := fsFlags.Bool("dry-run", false, "Log planned conversions without executing ffmpeg")
	jobs := fsFlags.Int("jobs", 1, "Number of concurrent ffmpeg conversions")
	cfgPath := fsFlags.String("config", "", "Optional JSON config path for hook notifications")
	if err := fsFlags.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*dir) == "" {
		return errors.New("-dir is required")
	}

	extSet := make(map[string]bool)
	for _, raw := range strings.Split(*extsFlag, ",") {
		e := strings.ToLower(strings.TrimSpace(raw))
		if e == "" {
			continue
		}
		if !strings.HasPrefix(e, ".") {
			e = "." + e
		}
		extSet[e] = true
	}

	var disp *hooks.Dispatcher
	if *cfgPath != "" {
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			return fmt.Errorf("load config: %w", err)
		}
		disp = hooks.NewDispatcher(cfg.Hooks, nil)
	}

	var files []string
	err := filepath.WalkDir(*dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return nil
		}
		if extSet[strings.ToLower(filepath.Ext(path))] {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("scan %s: %w", *dir, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	workers := *jobs
	if workers < 1 {
		workers = 1
	}

	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	var mu sync.Mutex
	converted, skipped, failed := 0, 0, 0

	for _, src := range files {
		if ctx.Err() != nil {
			break
		}
		dst := strings.TrimSuffix(src, filepath.Ext(src)) + ".opus"
		if _, err := os.Stat(dst); err == nil {
			mu.Lock()
			skipped++
			mu.Unlock()
			continue
		}
		if *dryRun {
			log.Printf("[dry-run] %s -> %s (opus %s)", src, dst, *bitrate)
			mu.Lock()
			converted++
			mu.Unlock()
			continue
		}

		wg.Add(1)
		sem <- struct{}{}
		go func(srcPath, dstPath string) {
			defer wg.Done()
			defer func() { <-sem }()

			var oldSize int64
			if st, err := os.Stat(srcPath); err == nil {
				oldSize = st.Size()
			}
			tmpPath := dstPath + ".tmp.opus"
			cmd := exec.CommandContext(ctx, *ffmpegBin,
				"-nostdin", "-y", "-v", "error",
				"-i", srcPath,
				"-vn", "-c:a", "libopus", "-b:a", *bitrate,
				"-map_metadata", "0",
				tmpPath,
			)
			if out, err := cmd.CombinedOutput(); err != nil {
				_ = os.Remove(tmpPath)
				log.Printf("convert failed for %s: %v (%s)", srcPath, err, strings.TrimSpace(string(out)))
				mu.Lock()
				failed++
				mu.Unlock()
				return
			}
			st, err := os.Stat(tmpPath)
			if err != nil || st.Size() == 0 {
				_ = os.Remove(tmpPath)
				log.Printf("convert produced empty file for %s", srcPath)
				mu.Lock()
				failed++
				mu.Unlock()
				return
			}
			if err := os.Rename(tmpPath, dstPath); err != nil {
				_ = os.Remove(tmpPath)
				log.Printf("rename failed for %s: %v", dstPath, err)
				mu.Lock()
				failed++
				mu.Unlock()
				return
			}
			if *deleteOrig {
				_ = os.Remove(srcPath)
			}
			if disp != nil {
				_, _ = disp.Dispatch(ctx, hooks.Event{
					Event:   hooks.EventCompleted,
					JobID:   filepath.Base(srcPath),
					OldPath: srcPath,
					NewPath: dstPath,
					OldSize: oldSize,
					NewSize: st.Size(),
				})
			}
			mu.Lock()
			converted++
			mu.Unlock()
		}(src, dst)
	}
	wg.Wait()

	log.Printf("audio-batch summary: total=%d converted=%d skipped=%d failed=%d", len(files), converted, skipped, failed)
	if failed > 0 {
		return fmt.Errorf("%d audio conversion(s) failed", failed)
	}
	return nil
}

func runNotifyTest(args []string) error {
	fsFlags := flag.NewFlagSet("notify-test", flag.ContinueOnError)
	cfgPath := fsFlags.String("config", "", "Path to JSON config file")
	eventName := fsFlags.String("event", string(hooks.EventCompleted), "Event type: completed or failed")
	oldPath := fsFlags.String("old-path", "/media/movies/Example.mkv", "Synthetic original path")
	newPath := fsFlags.String("new-path", "/media/movies/Example.AV1.mkv", "Synthetic output path")
	errText := fsFlags.String("error", "", "Synthetic error message (for failed events)")
	if err := fsFlags.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	evType := hooks.EventType(strings.ToLower(*eventName))
	if evType != hooks.EventCompleted && evType != hooks.EventFailed {
		return fmt.Errorf("unsupported event type %q (use completed or failed)", *eventName)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	disp := hooks.NewDispatcher(cfg.Hooks, nil)
	sent, err := disp.Dispatch(ctx, hooks.Event{
		Event:     evType,
		JobID:     "notify-test",
		OldPath:   *oldPath,
		NewPath:   *newPath,
		OldSize:   1024 * 1024 * 1000,
		NewSize:   1024 * 1024 * 450,
		Error:     *errText,
		Timestamp: time.Now().UTC(),
	})
	if err != nil {
		return fmt.Errorf("notify-test dispatch error (sent=%v): %w", sent, err)
	}
	if !sent {
		log.Printf("notify-test: no hooks enabled or matched (notify_mode=%s, webhook.enabled=%v)", cfg.Hooks.NotifyMode, cfg.Hooks.Webhook.Enabled)
		return nil
	}
	log.Printf("notify-test: successfully dispatched %s event (notify_mode=%s)", evType, cfg.Hooks.NotifyMode)
	return nil
}
