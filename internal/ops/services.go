package ops

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"trailhandoff/internal/api"
	"trailhandoff/internal/device"
	"trailhandoff/internal/executor"
	"trailhandoff/internal/ledger"
	"trailhandoff/internal/model"
	"trailhandoff/internal/transport"
)

// workerContract is linked into the independently built worker releases.
var workerContract = "portable"

func coordinator(ctx context.Context, log *slog.Logger) error {
	key, err := clusterKey()
	if err != nil {
		return err
	}
	devices, err := configuredDevices(key, 3*time.Second)
	if err != nil {
		return err
	}
	dsn, err := required("TRAIL_POSTGRES")
	if err != nil {
		return err
	}
	broker, err := required("TRAIL_BROKER")
	if err != nil {
		return err
	}
	poll, err := settingDuration("TRAIL_POLL", 80*time.Millisecond, 20*time.Millisecond, time.Second)
	if err != nil {
		return err
	}
	retry, err := settingDuration("TRAIL_RETRY", 800*time.Millisecond, 100*time.Millisecond, time.Minute)
	if err != nil {
		return err
	}
	initCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	store, err := ledger.Open(initCtx, dsn)
	cancel()
	if err != nil {
		return err
	}
	defer store.Close()
	runCtx, stop := context.WithCancel(ctx)
	pump := &transport.Pump{Source: store, Address: broker, Poll: poll, Retry: retry, Log: log}
	done := make(chan struct{})
	go func() {
		defer close(done)
		pump.Run(runCtx)
	}()
	defer func() {
		stop()
		<-done
	}()
	handler := api.Coordinator{Store: store, Devices: devices, Pump: pump, Key: key, Log: log}
	return api.Serve(runCtx, env("TRAIL_LISTEN", ":8080"), handler.Routes(), log)
}

func simulator(ctx context.Context, log *slog.Logger) error {
	key, err := clusterKey()
	if err != nil {
		return err
	}
	id, err := required("TRAIL_SIMULATOR_ID")
	if err != nil {
		return err
	}
	path, err := required("TRAIL_JOURNALS")
	if err != nil {
		return err
	}
	control, err := strconv.ParseBool(env("TRAIL_TEST_CONTROLS", "false"))
	if err != nil {
		return fmt.Errorf("TRAIL_TEST_CONTROLS must be a boolean")
	}
	authority, err := api.NewClient(env("TRAIL_API", "http://localhost:8080"), key, 3*time.Second)
	if err != nil {
		return err
	}
	store, err := device.Open(id, path, control, log)
	if err != nil {
		return err
	}
	defer store.Close()
	handler := api.DeviceServer{Store: store, Authority: authority, Log: log, Key: key}
	return api.Serve(ctx, env("TRAIL_LISTEN", ":8081"), handler.Routes(), log)
}

func worker(ctx context.Context, log *slog.Logger) error {
	key, err := clusterKey()
	if err != nil {
		return err
	}
	broker, err := required("TRAIL_BROKER")
	if err != nil {
		return err
	}
	owner, err := required("TRAIL_OWNER")
	if err != nil {
		return err
	}
	if !model.ValidOwner(owner) {
		return fmt.Errorf("TRAIL_OWNER must be legacy or modern")
	}
	if workerContract != "portable" && workerContract != owner {
		return fmt.Errorf("worker release %s cannot serve route %s", workerContract, owner)
	}
	id := env("TRAIL_WORKER_ID", owner+"-worker")
	if err := model.Name(id, "worker id"); err != nil {
		return err
	}
	parallel, err := settingInt("TRAIL_PARALLEL", 4, 1, 16)
	if err != nil {
		return err
	}
	deadline, err := settingDuration("TRAIL_ATTEMPT_TIMEOUT", 8*time.Second, time.Second, 30*time.Second)
	if err != nil {
		return err
	}
	co, err := api.NewClient(env("TRAIL_API", "http://localhost:8080"), key, deadline)
	if err != nil {
		return err
	}
	devices, err := configuredDevices(key, deadline)
	if err != nil {
		return err
	}
	endpoints := make(map[string]executor.Simulator, len(devices))
	for place, endpoint := range devices {
		endpoints[place] = endpoint
	}
	w := &executor.Worker{
		Coordinator: co, Devices: endpoints, Log: log, Deadline: deadline,
		ReceiptFirst: owner == model.Modern, Contract: workerContract,
		Consumer: transport.Consumer{Address: broker, Owner: owner, Worker: id, Parallel: parallel, Log: log},
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Run(runCtx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(out http.ResponseWriter, _ *http.Request) {
		out.Header().Set("Content-Type", "application/json")
		state := "ready"
		if !w.Ready() {
			state = "connecting"
			out.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(out).Encode(map[string]string{
			"status": state, "worker": id, "owner": owner, "release": workerContract,
		})
	})
	mux.HandleFunc("GET /v1/worker", func(out http.ResponseWriter, _ *http.Request) {
		out.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(out).Encode(w.Stats())
	})
	return api.Serve(runCtx, env("TRAIL_LISTEN", ":8082"), mux, log)
}

func probeHTTP(ctx context.Context, endpoint string) error {
	client := &http.Client{Timeout: 2 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	result, err := client.Do(req)
	if err != nil {
		return err
	}
	defer result.Body.Close()
	_, err = io.Copy(io.Discard, io.LimitReader(result.Body, 1024))
	if result.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP probe returned %d", result.StatusCode)
	}
	return err
}

func logs(dest io.Writer) *slog.Logger {
	level := slog.LevelInfo
	if os.Getenv("TRAIL_LOG") == "debug" {
		level = slog.LevelDebug
	}
	return slog.New(slog.NewJSONHandler(dest, &slog.HandlerOptions{Level: level}))
}
