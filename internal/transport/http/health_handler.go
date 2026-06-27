package http

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// PingFunc checks a downstream dependency. It returns an error when the
// dependency is unreachable.
type PingFunc func(c *gin.Context) error

// HealthHandler implements Kubernetes-style probes:
//   - liveness  (/healthz): is the process up? Always 200 unless the process is
//     wedged, in which case it will not respond at all.
//   - readiness (/readyz):  can the process serve traffic? 200 only when every
//     dependency ping succeeds, so a pod with a dead DB/Redis is removed from
//     the Service endpoints instead of erroring requests.
type HealthHandler struct {
	checks map[string]PingFunc
}

// NewHealthHandler constructs a HealthHandler with named readiness checks.
func NewHealthHandler(checks map[string]PingFunc) *HealthHandler {
	return &HealthHandler{checks: checks}
}

// Live handles GET /healthz.
func (h *HealthHandler) Live(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// Ready handles GET /readyz.
func (h *HealthHandler) Ready(c *gin.Context) {
	results := make(map[string]string, len(h.checks))
	healthy := true
	for name, check := range h.checks {
		if err := check(c); err != nil {
			results[name] = err.Error()
			healthy = false
			continue
		}
		results[name] = "ok"
	}
	status := http.StatusOK
	if !healthy {
		status = http.StatusServiceUnavailable
	}
	c.JSON(status, gin.H{"ready": healthy, "checks": results})
}
