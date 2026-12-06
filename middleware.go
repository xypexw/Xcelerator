package main

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/gofiber/fiber/v2"
	"github.com/google/uuid"
)

const (
	localTraceID = "traceId"
	localUserID  = "userId"
	localIdemKey = "idempotencyKey"
)

var uuidRegex = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

func traceIDMiddleware() fiber.Handler {
	return func(c *fiber.Ctx) error {
		traceID := strings.TrimSpace(c.Get("X-Trace-Id"))
		if traceID == "" {
			traceID = uuid.NewString()
		}
		c.Locals(localTraceID, traceID)
		c.Set("X-Trace-Id", traceID)
		return c.Next()
	}
}

func gatewayAuthMiddleware(gatewaySecret string) fiber.Handler {
	return func(c *fiber.Ctx) error {
		if gatewaySecret != "" {
			incoming := c.Get("X-Gateway-Secret")
			if subtle.ConstantTimeCompare([]byte(incoming), []byte(gatewaySecret)) != 1 {
				return writeError(c, fiber.StatusUnauthorized, "UNAUTHORIZED", "Invalid gateway credentials")
			}
		}

		rawUID := strings.TrimSpace(c.Get("X-User-Id"))
		uid, err := strconv.ParseInt(rawUID, 10, 64)
		if err != nil || uid <= 0 {
			return writeError(c, fiber.StatusUnauthorized, "UNAUTHORIZED", "Missing or invalid X-User-Id header")
		}

		c.Locals(localUserID, ID(strconv.FormatInt(uid, 10)))
		return c.Next()
	}
}

func requireIdempotencyMiddleware() fiber.Handler {
	return func(c *fiber.Ctx) error {
		key := strings.TrimSpace(c.Get("Idempotency"))
		if key == "" {
			key = strings.TrimSpace(c.Get("X-Idempotency-Key"))
		}
		if key == "" {
			return writeError(c, fiber.StatusBadRequest, "MISSING_IDEMPOTENCY_KEY",
				"Missing Idempotency header. All write operations require a UUID idempotency key.")
		}
		if !uuidRegex.MatchString(key) {
			return writeError(c, fiber.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY",
				"Invalid Idempotency key format. Must be a valid UUID.")
		}
		c.Locals(localIdemKey, key)
		return c.Next()
	}
}

func getTraceID(c *fiber.Ctx) string {
	if v, ok := c.Locals(localTraceID).(string); ok && v != "" {
		return v
	}
	return strings.TrimSpace(c.Get("X-Trace-Id"))
}

func getUserID(c *fiber.Ctx) ID {
	if v, ok := c.Locals(localUserID).(ID); ok {
		return v
	}
	return ""
}

func getIdempotencyKey(c *fiber.Ctx) string {
	if v, ok := c.Locals(localIdemKey).(string); ok {
		return v
	}
	return ""
}

func validateNumericParam(c *fiber.Ctx, name string) (ID, error) {
	raw := strings.TrimSpace(c.Params(name))
	uid, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || uid <= 0 {
		return "", fmtError(fiber.StatusBadRequest, "INVALID_PARAMETER", "Invalid "+name)
	}
	return ID(strconv.FormatInt(uid, 10)), nil
}

func fmtError(status int, code, msg string) *UpstreamError {
	return &UpstreamError{StatusCode: status, Code: code, Message: msg}
}

func writeError(c *fiber.Ctx, status int, code, msg string) error {
	return c.Status(status).JSON(ErrorEnvelope{
		Error:   code,
		Message: msg,
		TraceID: getTraceID(c),
	})
}

func handleUpstreamError(c *fiber.Ctx, err error) error {
	var ue *UpstreamError
	if errors.As(err, &ue) {
		status := ue.StatusCode
		code := ue.Code
		if code == "" {
			code = strings.ToUpper(strings.ReplaceAll(http.StatusText(status), " ", "_"))
		}
		return writeError(c, status, code, ue.Message)
	}
	return writeError(c, fiber.StatusBadGateway, "BAD_GATEWAY", "Upstream service request failed")
}
