package monkey

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"tp-wikimedia/common/docker"
)

type Config struct {
	Interval        time.Duration
	InitialDelay    time.Duration
	Cooldown        time.Duration
	Signal          string
	ControlPort     string
	TargetPrefixes  []string
	ExcludePrefixes []string
}

type ChaosMonkey struct {
	dockerClient *docker.Client
	config       Config
	rng          *rand.Rand

	mu         sync.Mutex
	lastKilled map[string]time.Time
}

func NewChaosMonkey(dockerClient *docker.Client, config Config) *ChaosMonkey {
	if config.Signal == "" {
		config.Signal = "SIGTERM"
	}
	return &ChaosMonkey{
		dockerClient: dockerClient,
		config:       config,
		rng:          rand.New(rand.NewSource(time.Now().UnixNano())),
		lastKilled:   make(map[string]time.Time),
	}
}

func (m *ChaosMonkey) Run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if m.config.ControlPort != "" {
		srv, err := m.startControlServer(ctx)
		if err != nil {
			return fmt.Errorf("starting control server: %w", err)
		}
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = srv.Shutdown(shutdownCtx)
		}()
	}

	if m.config.Interval <= 0 {
		slog.Info("periodic chaos strikes disabled (CHAOS_INTERVAL=0); listening for manual kill requests only")
		<-ctx.Done()
		return nil
	}

	if m.config.InitialDelay > 0 {
		slog.Info("waiting initial delay before starting chaos", "delay", m.config.InitialDelay)
		select {
		case <-time.After(m.config.InitialDelay):
		case <-ctx.Done():
			return nil
		}
	}

	ticker := time.NewTicker(m.config.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			m.strike(ctx)
		}
	}
}

func (m *ChaosMonkey) startControlServer(ctx context.Context) (*http.Server, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("/kill", func(w http.ResponseWriter, r *http.Request) {
		target := strings.TrimSpace(r.URL.Query().Get("target"))
		if target == "" {
			http.Error(w, "missing 'target' query parameter", http.StatusBadRequest)
			return
		}

		victim, err := m.KillTarget(r.Context(), target)
		if err != nil {
			slog.Warn("manual kill request failed", "target", target, "err", err)
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}

		msg := fmt.Sprintf("sent %s to %s (%s)\n", m.config.Signal, victim.ServiceName(), victim.ContainerName())
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(msg))
	})

	addr := ":" + m.config.ControlPort
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}

	srv := &http.Server{Handler: mux}
	go func() {
		slog.Info("control server listening for runtime kill requests", "addr", addr)
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("control server error", "err", err)
		}
	}()
	return srv, nil
}

// KillTarget finds a specific running container by service name, container name, or ID and sends the configured signal.
func (m *ChaosMonkey) KillTarget(ctx context.Context, target string) (docker.Container, error) {
	containers, err := m.dockerClient.ListRunningContainers(ctx)
	if err != nil {
		return docker.Container{}, fmt.Errorf("listing running containers: %w", err)
	}

	for _, c := range containers {
		svc := c.ServiceName()
		name := c.ContainerName()
		if svc == target || name == target || strings.HasPrefix(c.ID, target) || matchesPrefix(name, target) {
			slog.Info("manual kill triggered", "target", target, "service", svc, "container", name, "signal", m.config.Signal)
			if err := m.dockerClient.KillContainer(ctx, c.ID, m.config.Signal); err != nil {
				return docker.Container{}, err
			}
			m.recordKill(svc)
			return c, nil
		}
	}

	return docker.Container{}, fmt.Errorf("running container matching %q not found", target)
}

func (m *ChaosMonkey) strike(ctx context.Context) {
	containers, err := m.dockerClient.ListRunningContainers(ctx)
	if err != nil {
		slog.Error("failed to list running containers", "err", err)
		return
	}

	now := time.Now()
	candidates := m.filterCandidates(containers, now)
	if len(candidates) == 0 {
		slog.Debug("no eligible target containers found for chaos strike (all excluded or in cooldown)")
		return
	}

	victim := candidates[m.rng.Intn(len(candidates))]
	svc := victim.ServiceName()
	slog.Info("killing container",
		"service", svc,
		"container", victim.ContainerName(),
		"id", victim.ID[:12],
		"signal", m.config.Signal,
	)

	if err := m.dockerClient.KillContainer(ctx, victim.ID, m.config.Signal); err != nil {
		slog.Error("failed to kill container", "service", svc, "err", err)
		return
	}

	m.recordKill(svc)
}

func (m *ChaosMonkey) filterCandidates(containers []docker.Container, now time.Time) []docker.Container {
	var eligible []docker.Container
	for _, c := range containers {
		svc := c.ServiceName()
		name := c.ContainerName()

		if m.isExcluded(svc, name) {
			continue
		}
		if !m.isTarget(svc, name) {
			continue
		}
		if m.inCooldown(svc, now) {
			continue
		}
		eligible = append(eligible, c)
	}
	return eligible
}

func (m *ChaosMonkey) recordKill(serviceKey string) {
	if m.config.Cooldown <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastKilled[serviceKey] = time.Now()
}

func (m *ChaosMonkey) inCooldown(serviceKey string, now time.Time) bool {
	if m.config.Cooldown <= 0 {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	last, ok := m.lastKilled[serviceKey]
	if !ok {
		return false
	}
	return now.Sub(last) < m.config.Cooldown
}

func (m *ChaosMonkey) isExcluded(serviceName, containerName string) bool {
	for _, prefix := range m.config.ExcludePrefixes {
		if matchesPrefix(serviceName, prefix) || matchesPrefix(containerName, prefix) {
			return true
		}
	}
	return false
}

func (m *ChaosMonkey) isTarget(serviceName, containerName string) bool {
	if len(m.config.TargetPrefixes) == 0 {
		return true
	}
	for _, prefix := range m.config.TargetPrefixes {
		if matchesPrefix(serviceName, prefix) || matchesPrefix(containerName, prefix) {
			return true
		}
	}
	return false
}

func matchesPrefix(value, prefix string) bool {
	return value == prefix || strings.HasPrefix(value, prefix+"_") || strings.HasPrefix(value, prefix+"-")
}
