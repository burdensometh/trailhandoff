package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"trailhandoff/internal/model"
)

const (
	keyHeader   = "X-Trail-Cluster"
	maxRequest  = 5 << 20
	maxResponse = 64 << 20
)

type handler struct {
	log *slog.Logger
	key string
}

func write(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func read[T any](w http.ResponseWriter, r *http.Request) (T, error) {
	var value T
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		return value, model.Fail("invalid", "request body must be application/json")
	}
	reader := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequest))
	reader.DisallowUnknownFields()
	if err := reader.Decode(&value); err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			return value, model.Fail("too_large", "request body exceeds its size limit")
		}
		return value, model.Fail("invalid", "invalid JSON request: "+err.Error())
	}
	if err := reader.Decode(new(any)); !errors.Is(err, io.EOF) {
		return value, model.Fail("invalid", "request may contain only one JSON object")
	}
	return value, nil
}

func (h handler) result(w http.ResponseWriter, r *http.Request, result any, err error) {
	if err == nil {
		write(w, http.StatusOK, result)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/internal") {
		h.log.Debug("internal request failed", "method", r.Method, "path", r.URL.Path, "code", model.Code(err))
	}
	code := model.Code(err)
	var status int
	switch code {
	case "invalid":
		status = http.StatusBadRequest
	case "too_large":
		status = http.StatusRequestEntityTooLarge
	case "not_found":
		status = http.StatusNotFound
	case "forbidden":
		status = http.StatusForbidden
	case "conflict", "stale_epoch", "stale_authority", "authority_transferred",
		"issuer_bound", "too_late", "out_of_order", "proof_mismatch":
		status = http.StatusConflict
	case "journal_unavailable", "service_unavailable":
		status = http.StatusServiceUnavailable
	default:
		status = http.StatusInternalServerError
	}
	if errors.Is(err, context.DeadlineExceeded) {
		status = http.StatusGatewayTimeout
		code = "timeout"
	}
	message := http.StatusText(status)
	var problem *model.Problem
	if errors.As(err, &problem) {
		message = problem.Message
	}
	if status >= 500 {
		h.log.Warn("request could not complete", "method", r.Method, "path", r.URL.Path, "error", err)
	}
	write(w, status, model.Problem{Code: code, Message: message})
}

func (h handler) internal(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if h.key == "" || subtle.ConstantTimeCompare([]byte(h.key), []byte(r.Header.Get(keyHeader))) != 1 {
			h.result(w, r, nil, model.Fail("forbidden", "cluster authorization is required"))
			return
		}
		next(w, r)
	}
}

func handleValue[Out any](h handler, fn func(*http.Request) (Out, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		value, err := fn(r)
		h.result(w, r, value, err)
	}
}

func handleRequest[In, Out any](h handler, fn func(*http.Request, In) (Out, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		input, err := read[In](w, r)
		if err != nil {
			h.result(w, r, nil, err)
			return
		}
		value, err := fn(r, input)
		h.result(w, r, value, err)
	}
}

func queryNumber(r *http.Request, key string, fallback, minimum, maximum int64) (int64, error) {
	raw := r.URL.Query().Get(key)
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < minimum || value > maximum {
		return 0, model.Fail("invalid", fmt.Sprintf("%s must be between %d and %d", key, minimum, maximum))
	}
	return value, nil
}

func bounds(r *http.Request, key string) (int64, int, error) {
	position, err := queryNumber(r, key, 0, 0, 1<<63-1)
	if err != nil {
		return 0, 0, err
	}
	limit, err := model.PageSize(r.URL.Query().Get("limit"), 50)
	return position, limit, err
}

func Serve(ctx context.Context, addr string, routes http.Handler, log *slog.Logger) error {
	server := &http.Server{
		Addr: addr, Handler: routes, ReadHeaderTimeout: 4 * time.Second,
		ReadTimeout: 12 * time.Second, WriteTimeout: 40 * time.Second, IdleTimeout: 60 * time.Second,
		MaxHeaderBytes: 16 << 10,
		BaseContext:    func(_ net.Listener) context.Context { return ctx },
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(stop); err != nil {
			_ = server.Close()
		}
	}()
	log.Info("HTTP listening", "address", addr)
	err := server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		<-stopped
		return nil
	}
	return err
}
