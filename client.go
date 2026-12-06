package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gofiber/fiber/v2"
	"golang.org/x/sync/singleflight"
)

type UpstreamError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *UpstreamError) Error() string {
	return fmt.Sprintf("upstream %d (%s): %s", e.StatusCode, e.Code, e.Message)
}

type cachedMembership struct {
	data      UpstreamMembership
	expiresAt time.Time
}

type PeacockClient struct {
	baseURL              string
	publicStorageBaseURL string
	httpClient           *http.Client
	membershipTTL        time.Duration

	mu       sync.RWMutex
	mbsCache map[string]cachedMembership
	sf       singleflight.Group
}

func NewPeacockClient(cfg Config) *PeacockClient {
	transport := &http.Transport{
		MaxIdleConns:        200,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
		TLSClientConfig:     &tls.Config{InsecureSkipVerify: false},
	}
	return &PeacockClient{
		baseURL:              strings.TrimRight(cfg.BackendURL, "/"),
		publicStorageBaseURL: strings.TrimRight(cfg.PublicStorageBaseURL, "/"),
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   cfg.UpstreamTimeout,
		},
		membershipTTL: cfg.MembershipCacheTTL,
		mbsCache:      make(map[string]cachedMembership),
	}
}

func (p *PeacockClient) doRaw(
	ctx context.Context,
	traceID string,
	method string,
	path string,
	headers map[string]string,
	body []byte,
) (int, http.Header, []byte, error) {
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	var reader io.Reader
	if len(body) > 0 {
		reader = bytes.NewReader(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, p.baseURL+path, reader)
	if err != nil {
		return 0, nil, nil, &UpstreamError{
			StatusCode: fiber.StatusInternalServerError,
			Code:       "INTERNAL_SERVER_ERROR",
			Message:    "Failed to construct upstream request",
		}
	}

	if traceID != "" {
		req.Header.Set("X-Trace-Id", traceID)
	}
	req.Header.Set("Accept", "application/json")
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		if v != "" {
			req.Header.Set(k, v)
		}
	}

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return 0, nil, nil, &UpstreamError{
			StatusCode: fiber.StatusBadGateway,
			Code:       "BAD_GATEWAY",
			Message:    "Backend service unavailable",
		}
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, nil, &UpstreamError{
			StatusCode: fiber.StatusBadGateway,
			Code:       "BAD_GATEWAY",
			Message:    "Failed to read backend response",
		}
	}

	return resp.StatusCode, resp.Header, respBody, nil
}

func parseUpstreamError(status int, body []byte) *UpstreamError {
	var parsed UpstreamErrorBody
	if len(body) > 0 && json.Unmarshal(body, &parsed) == nil && (parsed.Message != "" || parsed.Error != "") {
		code := parsed.Error
		if code == "" {
			code = strings.ToUpper(strings.ReplaceAll(http.StatusText(status), " ", "_"))
		}
		msg := parsed.Message
		if msg == "" {
			msg = http.StatusText(status)
		}
		return &UpstreamError{StatusCode: status, Code: code, Message: msg}
	}
	msg := strings.TrimSpace(string(body))
	if msg == "" {
		msg = http.StatusText(status)
	}
	code := strings.ToUpper(strings.ReplaceAll(http.StatusText(status), " ", "_"))
	if code == "" {
		code = "UPSTREAM_ERROR"
	}
	return &UpstreamError{StatusCode: status, Code: code, Message: msg}
}

func (p *PeacockClient) DoJSON(
	ctx context.Context,
	traceID string,
	method string,
	path string,
	headers map[string]string,
	reqBody any,
	out any,
) error {
	var bodyBytes []byte
	if reqBody != nil {
		encoded, err := json.Marshal(reqBody)
		if err != nil {
			return &UpstreamError{
				StatusCode: fiber.StatusInternalServerError,
				Code:       "INTERNAL_SERVER_ERROR",
				Message:    "Failed to encode upstream request",
			}
		}
		bodyBytes = encoded
	}

	status, _, respBody, err := p.doRaw(ctx, traceID, method, path, headers, bodyBytes)
	if err != nil {
		return err
	}
	if status >= 400 {
		return parseUpstreamError(status, respBody)
	}
	if out != nil && len(bytes.TrimSpace(respBody)) > 0 {
		if err := json.Unmarshal(respBody, out); err != nil {
			return &UpstreamError{
				StatusCode: fiber.StatusBadGateway,
				Code:       "BAD_GATEWAY",
				Message:    "Invalid JSON returned by backend service",
			}
		}
	}
	return nil
}

func (p *PeacockClient) ForwardRaw(
	c *fiber.Ctx,
	method string,
	path string,
	extraHeaders map[string]string,
	bodyOverride []byte,
) error {
	body := bodyOverride
	if body == nil {
		body = c.Body()
	}

	headers := map[string]string{
		"X-User-Id": string(getUserID(c)),
	}
	if ct := strings.TrimSpace(c.Get("Content-Type")); ct != "" {
		headers["Content-Type"] = ct
	}
	if acc := strings.TrimSpace(c.Get("Accept")); acc != "" {
		headers["Accept"] = acc
	}
	for k, v := range extraHeaders {
		if v != "" {
			headers[k] = v
		}
	}

	status, respHeader, respBody, err := p.doRaw(c.UserContext(), getTraceID(c), method, path, headers, body)
	if err != nil {
		return handleUpstreamError(c, err)
	}
	if status >= 400 {
		return handleUpstreamError(c, parseUpstreamError(status, respBody))
	}

	if ct := respHeader.Get("Content-Type"); ct != "" {
		c.Set("Content-Type", ct)
	}
	c.Status(status)
	if len(respBody) == 0 {
		return nil
	}
	return c.Send(respBody)
}

func (p *PeacockClient) GetMyMembership(
	ctx context.Context,
	traceID string,
	userID ID,
	teamID ID,
	fresh bool,
) (*UpstreamMembership, error) {
	if !teamID.ValidNumeric() {
		return nil, &UpstreamError{StatusCode: fiber.StatusBadRequest, Code: "INVALID_PARAMETER", Message: "Invalid teamId"}
	}
	cacheKey := string(userID) + ":" + string(teamID)

	if !fresh && p.membershipTTL > 0 {
		p.mu.RLock()
		entry, ok := p.mbsCache[cacheKey]
		p.mu.RUnlock()
		if ok && time.Now().Before(entry.expiresAt) {
			cp := entry.data
			return &cp, nil
		}
	}

	sfKey := cacheKey
	if fresh {
		sfKey += ":fresh:" + traceID
	}

	val, err, _ := p.sf.Do(sfKey, func() (any, error) {
		var mbs UpstreamMembership
		err := p.DoJSON(
			ctx,
			traceID,
			http.MethodGet,
			fmt.Sprintf("/api/v1/teams/%s/memberships/me", teamID),
			map[string]string{"X-User-Id": string(userID)},
			nil,
			&mbs,
		)
		if err != nil {
			if ue, ok := err.(*UpstreamError); ok {
				low := strings.ToLower(ue.Message)
				switch {
				case strings.Contains(low, "doesn't belong") || strings.Contains(low, "not belong"):
					return nil, &UpstreamError{
						StatusCode: fiber.StatusForbidden,
						Code:       "FORBIDDEN",
						Message:    "You are not a member of this team",
					}
				case strings.Contains(low, "team does not exist"):
					return nil, &UpstreamError{
						StatusCode: fiber.StatusNotFound,
						Code:       "NOT_FOUND",
						Message:    "Team not found",
					}
				case strings.Contains(low, "user does not exist"):
					return nil, &UpstreamError{
						StatusCode: fiber.StatusUnauthorized,
						Code:       "UNAUTHORIZED",
						Message:    "User does not exist",
					}
				}
			}
			return nil, err
		}
		if p.membershipTTL > 0 {
			p.mu.Lock()
			p.mbsCache[cacheKey] = cachedMembership{
				data:      mbs,
				expiresAt: time.Now().Add(p.membershipTTL),
			}
			p.mu.Unlock()
		}
		return mbs, nil
	})
	if err != nil {
		return nil, err
	}
	mbs := val.(UpstreamMembership)
	return &mbs, nil
}

func (p *PeacockClient) EvictMembership(userID, teamID ID) {
	p.mu.Lock()
	delete(p.mbsCache, string(userID)+":"+string(teamID))
	p.mu.Unlock()
}

func (p *PeacockClient) EvictTeamMemberships(teamID ID) {
	suffix := ":" + string(teamID)
	p.mu.Lock()
	for k := range p.mbsCache {
		if strings.HasSuffix(k, suffix) {
			delete(p.mbsCache, k)
		}
	}
	p.mu.Unlock()
}

func (p *PeacockClient) Ping(ctx context.Context) bool {
	pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	status, _, _, err := p.doRaw(pingCtx, "", http.MethodGet, "/actuator/health", nil, nil)
	return err == nil && status == http.StatusOK
}
