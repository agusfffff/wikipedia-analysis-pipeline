package docker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Container struct {
	ID     string            `json:"Id"`
	Names  []string          `json:"Names"`
	State  string            `json:"State"`
	Labels map[string]string `json:"Labels"`
}

// ServiceName returns the docker-compose service label if present, or falls back to the container name.
func (c Container) ServiceName() string {
	if svc, ok := c.Labels["com.docker.compose.service"]; ok && svc != "" {
		return svc
	}
	if len(c.Names) > 0 {
		return strings.TrimPrefix(c.Names[0], "/")
	}
	return c.ID
}

// ContainerName returns the primary container name without the leading slash.
func (c Container) ContainerName() string {
	if len(c.Names) > 0 {
		return strings.TrimPrefix(c.Names[0], "/")
	}
	return c.ID
}

type Client struct {
	httpClient *http.Client
}

func NewClient(socketPath string) *Client {
	dialer := &net.Dialer{
		Timeout: 5 * time.Second,
	}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socketPath)
		},
	}
	return &Client{
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   10 * time.Second,
		},
	}
}

func (c *Client) ListRunningContainers(ctx context.Context) ([]Container, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost/containers/json", nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("requesting containers list: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("unexpected status %d listing containers: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var containers []Container
	if err := json.NewDecoder(resp.Body).Decode(&containers); err != nil {
		return nil, fmt.Errorf("decoding containers list: %w", err)
	}
	return containers, nil
}

func (c *Client) KillContainer(ctx context.Context, idOrName string, signal string) error {
	if signal == "" {
		signal = "SIGTERM"
	}
	escapedID := url.PathEscape(idOrName)
	escapedSig := url.QueryEscape(signal)
	endpoint := fmt.Sprintf("http://localhost/containers/%s/kill?signal=%s", escapedID, escapedSig)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("sending %s to container %s: %w", signal, idOrName, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("unexpected status %d sending %s to container %s: %s", resp.StatusCode, signal, idOrName, strings.TrimSpace(string(body)))
	}

	return nil
}

func (c *Client) StartContainer(ctx context.Context, idOrName string) error {
	escapedID := url.PathEscape(idOrName)
	endpoint := fmt.Sprintf("http://localhost/containers/%s/start", escapedID)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("starting container %s: %w", idOrName, err)
	}
	defer resp.Body.Close()

	// 204 No Content = started, 304 Not Modified = already running
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusNotModified && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("unexpected status %d starting container %s: %s", resp.StatusCode, idOrName, strings.TrimSpace(string(body)))
	}

	return nil
}

