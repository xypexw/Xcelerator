package main

import (
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/logger"
	"github.com/gofiber/fiber/v2/middleware/recover"
)

type Config struct {
	Port                 string
	BackendURL           string
	PublicStorageBaseURL string
	GatewaySecret        string
	MembershipCacheTTL   time.Duration
	UpstreamTimeout      time.Duration
}

func LoadConfig() Config {
	backendURL := strings.TrimRight(getEnv("BACKEND_URL", getEnv("XTR_BASE_URL", "http://peacock-app:8080")), "/")
	cacheSec := getEnvInt("MEMBERSHIP_CACHE_TTL_SEC", 15, true)
	timeoutSec := getEnvInt("UPSTREAM_TIMEOUT_SEC", 15, false)

	return Config{
		Port:                 getEnv("PORT", "8081"),
		BackendURL:           backendURL,
		PublicStorageBaseURL: strings.TrimRight(getEnv("PUBLIC_STORAGE_BASE_URL", ""), "/"),
		GatewaySecret:        getEnv("BFF_GATEWAY_SECRET", ""),
		MembershipCacheTTL:   time.Duration(cacheSec) * time.Second,
		UpstreamTimeout:      time.Duration(timeoutSec) * time.Second,
	}
}

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok {
		return strings.TrimSpace(val)
	}
	return fallback
}

func getEnvInt(key string, fallback int, allowZero bool) int {
	val, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(val) == "" {
		return fallback
	}
	n, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil || (!allowZero && n <= 0) || (allowZero && n < 0) {
		return fallback
	}
	return n
}

func buildApp(cfg Config, client *PeacockClient) *fiber.App {
	app := fiber.New(fiber.Config{
		AppName:               "Xcelerator BFF v2.0.0",
		DisableStartupMessage: false,
		ReadTimeout:           15 * time.Second,
		WriteTimeout:          30 * time.Second,
		IdleTimeout:           120 * time.Second,
		BodyLimit:             2 * 1024 * 1024,
		ErrorHandler: func(c *fiber.Ctx, err error) error {
			code := fiber.StatusInternalServerError
			errCode := "INTERNAL_SERVER_ERROR"
			if e, ok := err.(*fiber.Error); ok {
				code = e.Code
				errCode = strings.ToUpper(strings.ReplaceAll(http.StatusText(code), " ", "_"))
				if errCode == "" {
					errCode = "HTTP_ERROR"
				}
			}
			return writeError(c, code, errCode, err.Error())
		},
	})

	app.Use(recover.New(recover.Config{EnableStackTrace: true}))
	app.Use(traceIDMiddleware())
	app.Use(logger.New(logger.Config{
		Format:     "${time} | ${status} | ${latency} | ${method} ${path} | TraceID: ${locals:traceId}\n",
		TimeFormat: "2006-01-02 15:04:05",
		TimeZone:   "UTC",
	}))

	app.Get("/health", func(c *fiber.Ctx) error {
		backendStatus := "DOWN"
		if client.Ping(c.UserContext()) {
			backendStatus = "UP"
		}
		return c.Status(fiber.StatusOK).JSON(fiber.Map{
			"service":   "xcelerator",
			"status":    "UP",
			"backend":   backendStatus,
			"version":   "2.0.0",
			"timestamp": time.Now().UTC().Format(time.RFC3339),
		})
	})

	bff := app.Group("/bff", gatewayAuthMiddleware(cfg.GatewaySecret))

	// ---- Read Aggregation Routes (no idempotency header) ----
	bff.Get("/bootstrap", handleBootstrap(client))

	bff.Get("/users/me", handleUserMe(client))
	bff.Get("/users/:userId", handleUserByID(client))
	bff.Get("/users", handleUsersBulk(client))

	bff.Get("/teams/:teamId/overview", handleTeamOverview(client))
	bff.Get("/teams/:teamId/channels", handleTeamChannels(client))
	bff.Get("/teams/:teamId/channels/:channelId/messages", handleChannelMessages(client))
	bff.Get("/teams/:teamId/posts", handleTeamPosts(client))
	bff.Get("/teams/:teamId/posts/:postId", handlePostDetail(client))
	bff.Get("/teams/:teamId/posts/:postId/comments", handlePostComments(client))
	bff.Get("/teams/:teamId/events", handleTeamEvents(client))
	bff.Get("/teams/:teamId/members", handleTeamMembers(client))
	bff.Get("/teams/:teamId/emojis", handleTeamEmojis(client))

	bff.Get("/dm/sessions", handleDMSessions(client))
	bff.Get("/dm/sessions/with/:targetUserId", handleDMSessionWith(client))
	bff.Get("/dm/sessions/:sessionId/messages", handleDMMessages(client))

	// ---- Storage & WS-Ticket Routes (non-idempotent) ----
	bff.Post("/storage/public/upload-policy", handlePublicUploadPolicy(client))
	bff.Post("/storage/private/upload-policy", handlePrivateUploadPolicy(client))
	bff.Get("/storage/private/download-url", handlePrivateDownloadURL(client))
	bff.Post("/storage/private/batch-download-urls", handlePrivateBatchDownloadURLs(client))
	bff.Post("/ws-ticket", handleWsTicket(client))

	// ---- Idempotent Write Routes ----
	idem := requireIdempotencyMiddleware()

	bff.Delete("/users/me/avatar", idem, forwardUserScoped(client, http.MethodDelete, func(c *fiber.Ctx) (string, error) {
		return "/api/auth/delete-avatar", nil
	}))

	bff.Post("/teams", idem, forwardUserScoped(client, http.MethodPost, func(c *fiber.Ctx) (string, error) {
		return "/api/v1/teams", nil
	}))
	bff.Put("/teams/:teamId", idem, forwardUserScoped(client, http.MethodPut, func(c *fiber.Ctx) (string, error) {
		id, err := validateNumericParam(c, "teamId")
		if err != nil {
			return "", err
		}
		return "/api/v1/teams/" + string(id), nil
	}))
	bff.Delete("/teams/:teamId", idem, handleDeleteTeam(client))

	bff.Post("/teams/:teamId/members", idem, handleAddMember(client))
	bff.Put("/teams/:teamId/members/:membershipId", idem, handleUpdateMember(client))
	bff.Delete("/teams/:teamId/members/:membershipId", idem, handleDeleteMember(client))

	bff.Post("/teams/:teamId/channels", idem, forwardTeamScoped(client, http.MethodPost, func(c *fiber.Ctx) (string, error) {
		id, err := validateNumericParam(c, "teamId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/teams/%s/channels", id), nil
	}))
	bff.Put("/teams/:teamId/channels/:channelId", idem, forwardTeamScoped(client, http.MethodPut, func(c *fiber.Ctx) (string, error) {
		tid, err := validateNumericParam(c, "teamId")
		if err != nil {
			return "", err
		}
		cid, err := validateNumericParam(c, "channelId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/teams/%s/channels/%s", tid, cid), nil
	}))
	bff.Delete("/teams/:teamId/channels/:channelId", idem, forwardTeamScoped(client, http.MethodDelete, func(c *fiber.Ctx) (string, error) {
		tid, err := validateNumericParam(c, "teamId")
		if err != nil {
			return "", err
		}
		cid, err := validateNumericParam(c, "channelId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/teams/%s/channels/%s", tid, cid), nil
	}))

	bff.Post("/teams/:teamId/channels/:channelId/messages", idem, forwardTeamScoped(client, http.MethodPost, func(c *fiber.Ctx) (string, error) {
		cid, err := validateNumericParam(c, "channelId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/channels/%s/messages", cid), nil
	}))
	bff.Put("/teams/:teamId/channels/:channelId/messages/:messageId", idem, forwardTeamScoped(client, http.MethodPut, func(c *fiber.Ctx) (string, error) {
		cid, err := validateNumericParam(c, "channelId")
		if err != nil {
			return "", err
		}
		mid, err := validateNumericParam(c, "messageId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/channels/%s/messages/%s", cid, mid), nil
	}))
	bff.Delete("/teams/:teamId/channels/:channelId/messages/:messageId", idem, forwardTeamScoped(client, http.MethodDelete, func(c *fiber.Ctx) (string, error) {
		cid, err := validateNumericParam(c, "channelId")
		if err != nil {
			return "", err
		}
		mid, err := validateNumericParam(c, "messageId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/channels/%s/messages/%s", cid, mid), nil
	}))

	bff.Post("/teams/:teamId/posts", idem, forwardTeamScoped(client, http.MethodPost, func(c *fiber.Ctx) (string, error) {
		tid, err := validateNumericParam(c, "teamId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/teams/%s/posts", tid), nil
	}))
	bff.Put("/teams/:teamId/posts/:postId", idem, forwardTeamScoped(client, http.MethodPut, func(c *fiber.Ctx) (string, error) {
		tid, err := validateNumericParam(c, "teamId")
		if err != nil {
			return "", err
		}
		pid, err := validateNumericParam(c, "postId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/teams/%s/posts/%s", tid, pid), nil
	}))
	bff.Delete("/teams/:teamId/posts/:postId", idem, forwardTeamScoped(client, http.MethodDelete, func(c *fiber.Ctx) (string, error) {
		tid, err := validateNumericParam(c, "teamId")
		if err != nil {
			return "", err
		}
		pid, err := validateNumericParam(c, "postId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/teams/%s/posts/%s", tid, pid), nil
	}))

	bff.Post("/teams/:teamId/posts/:postId/comments", idem, forwardTeamScoped(client, http.MethodPost, func(c *fiber.Ctx) (string, error) {
		pid, err := validateNumericParam(c, "postId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/posts/%s/comments", pid), nil
	}))
	bff.Put("/teams/:teamId/posts/:postId/comments/:commentId", idem, forwardTeamScoped(client, http.MethodPut, func(c *fiber.Ctx) (string, error) {
		pid, err := validateNumericParam(c, "postId")
		if err != nil {
			return "", err
		}
		cid, err := validateNumericParam(c, "commentId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/posts/%s/comments/%s", pid, cid), nil
	}))
	bff.Delete("/teams/:teamId/posts/:postId/comments/:commentId", idem, forwardTeamScoped(client, http.MethodDelete, func(c *fiber.Ctx) (string, error) {
		pid, err := validateNumericParam(c, "postId")
		if err != nil {
			return "", err
		}
		cid, err := validateNumericParam(c, "commentId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/posts/%s/comments/%s", pid, cid), nil
	}))

	bff.Post("/teams/:teamId/events", idem, forwardTeamScoped(client, http.MethodPost, func(c *fiber.Ctx) (string, error) {
		tid, err := validateNumericParam(c, "teamId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/teams/%s/events", tid), nil
	}))
	bff.Delete("/teams/:teamId/events/:eventId", idem, forwardTeamScoped(client, http.MethodDelete, func(c *fiber.Ctx) (string, error) {
		tid, err := validateNumericParam(c, "teamId")
		if err != nil {
			return "", err
		}
		eid, err := validateNumericParam(c, "eventId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/teams/%s/events/%s", tid, eid), nil
	}))

	bff.Delete("/teams/:teamId/emojis/:emojiName", idem, forwardUserScoped(client, http.MethodDelete, func(c *fiber.Ctx) (string, error) {
		tid, err := validateNumericParam(c, "teamId")
		if err != nil {
			return "", err
		}
		emojiName := strings.TrimSpace(c.Params("emojiName"))
		if emojiName == "" {
			return "", fmtError(fiber.StatusBadRequest, "INVALID_PARAMETER", "Invalid emojiName")
		}
		return fmt.Sprintf("/api/v1/teams/%s/emojis/%s", tid, url.PathEscape(emojiName)), nil
	}))

	bff.Post("/dm/sessions", idem, handleCreateDMSession(client))
	bff.Post("/dm/sessions/:sessionId/messages", idem, forwardUserScoped(client, http.MethodPost, func(c *fiber.Ctx) (string, error) {
		sid, err := validateNumericParam(c, "sessionId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/private-sessions/%s/messages", sid), nil
	}))
	bff.Put("/dm/sessions/:sessionId/messages/:messageId", idem, forwardUserScoped(client, http.MethodPut, func(c *fiber.Ctx) (string, error) {
		sid, err := validateNumericParam(c, "sessionId")
		if err != nil {
			return "", err
		}
		mid, err := validateNumericParam(c, "messageId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/private-sessions/%s/messages/%s", sid, mid), nil
	}))
	bff.Delete("/dm/sessions/:sessionId/messages/:messageId", idem, forwardUserScoped(client, http.MethodDelete, func(c *fiber.Ctx) (string, error) {
		sid, err := validateNumericParam(c, "sessionId")
		if err != nil {
			return "", err
		}
		mid, err := validateNumericParam(c, "messageId")
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("/api/v1/private-sessions/%s/messages/%s", sid, mid), nil
	}))

	return app
}

func main() {
	cfg := LoadConfig()
	log.Printf("[INFO] Xcelerator BFF v2.0.0 starting: backend=%s port=%s mbsCacheTTL=%s",
		cfg.BackendURL, cfg.Port, cfg.MembershipCacheTTL)

	client := NewPeacockClient(cfg)
	app := buildApp(cfg, client)

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Println("[INFO] Shutting down Xcelerator BFF...")
		if err := app.ShutdownWithTimeout(10 * time.Second); err != nil {
			log.Printf("[WARN] Graceful shutdown error: %v", err)
		}
	}()

	listenAddr := ":" + cfg.Port
	if err := app.Listen(listenAddr); err != nil {
		log.Fatalf("[FATAL] Server failed to start on %s: %v", listenAddr, err)
	}
}
