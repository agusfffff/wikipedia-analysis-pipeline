package monkey

import (
	"context"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"tp-wikimedia/chaos_monkey/docker"
)

type Config struct {
	Interval        time.Duration
	InitialDelay    time.Duration
	TargetPrefixes  []string
	ExcludePrefixes []string
}

type ChaosMonkey struct {
	dockerClient *docker.Client
	config       Config
	rng          *rand.Rand
}

func NewChaosMonkey(dockerClient *docker.Client, config Config) *ChaosMonkey {
	return &ChaosMonkey{
		dockerClient: dockerClient,
		config:       config,
		rng:          rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (m *ChaosMonkey) Run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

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

func (m *ChaosMonkey) strike(ctx context.Context) {
	containers, err := m.dockerClient.ListRunningContainers(ctx)
	if err != nil {
		slog.Error("failed to list running containers", "err", err)
		return
	}

	candidates := m.filterCandidates(containers)
	if len(candidates) == 0 {
		slog.Warn("no eligible target containers found for chaos strike")
		return
	}

	victim := candidates[m.rng.Intn(len(candidates))]
	slog.Info("killing container", "service", victim.ServiceName(), "container", victim.ContainerName(), "id", victim.ID[:12])

	if err := m.dockerClient.KillContainer(ctx, victim.ID); err != nil {
		slog.Error("failed to kill container", "service", victim.ServiceName(), "err", err)
		return
	}
}

func (m *ChaosMonkey) filterCandidates(containers []docker.Container) []docker.Container {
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
		eligible = append(eligible, c)
	}
	return eligible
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

