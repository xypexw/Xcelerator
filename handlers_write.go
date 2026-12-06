package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/gofiber/fiber/v2"
)

var allowedAssignableRoles = map[string]struct{}{
	"ADMIN":  {},
	"LEADER": {},
	"MEMBER": {},
	"READER": {},
}

func forwardUserScoped(client *PeacockClient, method string, pathFn func(c *fiber.Ctx) (string, error)) fiber.Handler {
	return func(c *fiber.Ctx) error {
		path, err := pathFn(c)
		if err != nil {
			return handleUpstreamError(c, err)
		}
		return client.ForwardRaw(c, method, path, map[string]string{
			"X-Idempotency-Key": getIdempotencyKey(c),
		}, nil)
	}
}

func forwardTeamScoped(client *PeacockClient, method string, pathFn func(c *fiber.Ctx) (string, error)) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		path, err := pathFn(c)
		if err != nil {
			return handleUpstreamError(c, err)
		}
		mbs, err := client.GetMyMembership(c.UserContext(), getTraceID(c), getUserID(c), teamID, false)
		if err != nil {
			return handleUpstreamError(c, err)
		}
		return client.ForwardRaw(c, method, path, map[string]string{
			"X-Idempotency-Key": getIdempotencyKey(c),
			"X-Membership-Id":   string(mbs.MembershipID),
		}, nil)
	}
}

// DELETE /bff/teams/:teamId (fresh membership, injects X-User-Role, evicts cache)
func handleDeleteTeam(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		mbs, err := client.GetMyMembership(c.UserContext(), getTraceID(c), getUserID(c), teamID, true)
		if err != nil {
			return handleUpstreamError(c, err)
		}
		role := strings.ToUpper(strings.TrimSpace(mbs.Role))
		if role != "OWNER" && role != "ADMIN" {
			return writeError(c, fiber.StatusForbidden, "FORBIDDEN", "Only team OWNER or ADMIN can delete a team")
		}

		err = client.ForwardRaw(c, http.MethodDelete, fmt.Sprintf("/api/v1/teams/%s", teamID), map[string]string{
			"X-Idempotency-Key": getIdempotencyKey(c),
			"X-User-Role":       role,
		}, nil)
		if err == nil && c.Response().StatusCode() < 400 {
			client.EvictTeamMemberships(teamID)
		}
		return err
	}
}

// POST /bff/teams/:teamId/members (closes PeacockXTR CreateMembershipService missing RBAC)
func handleAddMember(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}

		var body struct {
			TargetUserID ID     `json:"targetUserId"`
			Role         string `json:"role"`
		}
		if err := json.Unmarshal(c.Body(), &body); err != nil {
			return writeError(c, fiber.StatusBadRequest, "INVALID_JSON", "Invalid JSON request body")
		}
		if !body.TargetUserID.ValidNumeric() {
			return writeError(c, fiber.StatusBadRequest, "INVALID_PARAMETER", "Valid numeric targetUserId is required")
		}
		role := strings.ToUpper(strings.TrimSpace(body.Role))
		if _, ok := allowedAssignableRoles[role]; !ok {
			return writeError(c, fiber.StatusBadRequest, "INVALID_ROLE",
				"Role must be one of ADMIN, LEADER, MEMBER, READER")
		}

		mbs, err := client.GetMyMembership(c.UserContext(), getTraceID(c), getUserID(c), teamID, true)
		if err != nil {
			return handleUpstreamError(c, err)
		}
		callerRole := strings.ToUpper(strings.TrimSpace(mbs.Role))
		if callerRole != "OWNER" && callerRole != "ADMIN" {
			return writeError(c, fiber.StatusForbidden, "FORBIDDEN", "Only team OWNER or ADMIN can add members")
		}

		targetNum, _ := strconv.ParseInt(string(body.TargetUserID), 10, 64)
		cleanBody, _ := json.Marshal(map[string]any{
			"targetUserId": targetNum,
			"role":         role,
		})

		return client.ForwardRaw(c, http.MethodPost, fmt.Sprintf("/api/v1/teams/%s/memberships", teamID), map[string]string{
			"X-Idempotency-Key": getIdempotencyKey(c),
		}, cleanBody)
	}
}

func fetchTeamMemberTarget(client *PeacockClient, c *fiber.Ctx, teamID, targetMembershipID ID) (*UpstreamMembership, []UpstreamMembership, error) {
	var list []UpstreamMembership
	err := client.DoJSON(c.UserContext(), getTraceID(c), http.MethodGet, fmt.Sprintf("/api/v1/teams/%s/memberships", teamID), map[string]string{
		"X-User-Id": string(getUserID(c)),
	}, nil, &list)
	if err != nil {
		return nil, nil, err
	}
	for i := range list {
		if list[i].MembershipID == targetMembershipID {
			return &list[i], list, nil
		}
	}
	return nil, list, fmtError(fiber.StatusNotFound, "NOT_FOUND", "Membership does not belong to this team")
}

// PUT /bff/teams/:teamId/members/:membershipId (closes cross-team IDOR & OWNER escalation)
func handleUpdateMember(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		targetMbsID, err := validateNumericParam(c, "membershipId")
		if err != nil {
			return handleUpstreamError(c, err)
		}

		var body struct {
			Role string `json:"role"`
		}
		if err := json.Unmarshal(c.Body(), &body); err != nil {
			return writeError(c, fiber.StatusBadRequest, "INVALID_JSON", "Invalid JSON request body")
		}
		newRole := strings.ToUpper(strings.TrimSpace(body.Role))
		if _, ok := allowedAssignableRoles[newRole]; !ok {
			return writeError(c, fiber.StatusBadRequest, "INVALID_ROLE",
				"Role must be one of ADMIN, LEADER, MEMBER, READER")
		}

		callerMbs, err := client.GetMyMembership(c.UserContext(), getTraceID(c), getUserID(c), teamID, true)
		if err != nil {
			return handleUpstreamError(c, err)
		}
		callerRole := strings.ToUpper(strings.TrimSpace(callerMbs.Role))
		if callerRole != "OWNER" && callerRole != "ADMIN" {
			return writeError(c, fiber.StatusForbidden, "FORBIDDEN", "Only team OWNER or ADMIN can update member roles")
		}

		target, _, err := fetchTeamMemberTarget(client, c, teamID, targetMbsID)
		if err != nil {
			return handleUpstreamError(c, err)
		}
		if strings.EqualFold(target.Role, "OWNER") {
			return writeError(c, fiber.StatusForbidden, "FORBIDDEN", "Cannot modify team owner role")
		}

		cleanBody, _ := json.Marshal(map[string]string{"role": newRole})
		err = client.ForwardRaw(c, http.MethodPut, fmt.Sprintf("/api/v1/teams/%s/memberships/%s", teamID, targetMbsID), map[string]string{
			"X-Idempotency-Key": getIdempotencyKey(c),
			"X-Membership-Id":   string(callerMbs.MembershipID),
		}, cleanBody)
		if err == nil && c.Response().StatusCode() < 400 {
			client.EvictTeamMemberships(teamID)
		}
		return err
	}
}

// DELETE /bff/teams/:teamId/members/:membershipId (closes cross-team IDOR & self-param bypass)
func handleDeleteMember(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		targetMbsID, err := validateNumericParam(c, "membershipId")
		if err != nil {
			return handleUpstreamError(c, err)
		}

		callerMbs, err := client.GetMyMembership(c.UserContext(), getTraceID(c), getUserID(c), teamID, true)
		if err != nil {
			return handleUpstreamError(c, err)
		}
		target, allMembers, err := fetchTeamMemberTarget(client, c, teamID, targetMbsID)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		isSelf := target.MembershipID == callerMbs.MembershipID
		callerRole := strings.ToUpper(strings.TrimSpace(callerMbs.Role))
		isAdmin := callerRole == "OWNER" || callerRole == "ADMIN"

		if !isSelf && !isAdmin {
			return writeError(c, fiber.StatusForbidden, "FORBIDDEN", "You are not allowed to remove this member")
		}
		if !isSelf && strings.EqualFold(target.Role, "OWNER") {
			return writeError(c, fiber.StatusForbidden, "FORBIDDEN", "Cannot remove team owner")
		}
		if isSelf && strings.EqualFold(target.Role, "OWNER") {
			ownerCount := 0
			for _, m := range allMembers {
				if strings.EqualFold(m.Role, "OWNER") {
					ownerCount++
				}
			}
			if ownerCount <= 1 {
				return writeError(c, fiber.StatusBadRequest, "LAST_OWNER",
					"Last team owner cannot leave; delete the team instead")
			}
		}

		err = client.ForwardRaw(c, http.MethodDelete, fmt.Sprintf("/api/v1/teams/%s/memberships/%s", teamID, targetMbsID), map[string]string{
			"X-Idempotency-Key": getIdempotencyKey(c),
			"X-Membership-Id":   string(callerMbs.MembershipID),
		}, nil)
		if err == nil && c.Response().StatusCode() < 400 {
			client.EvictTeamMemberships(teamID)
		}
		return err
	}
}

// POST /bff/dm/sessions (blocks self-DM)
func handleCreateDMSession(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		var body struct {
			TargetUserID ID `json:"targetUserId"`
		}
		if err := json.Unmarshal(c.Body(), &body); err != nil {
			return writeError(c, fiber.StatusBadRequest, "INVALID_JSON", "Invalid JSON request body")
		}
		if !body.TargetUserID.ValidNumeric() {
			return writeError(c, fiber.StatusBadRequest, "INVALID_PARAMETER", "Valid numeric targetUserId is required")
		}
		if body.TargetUserID == getUserID(c) {
			return writeError(c, fiber.StatusBadRequest, "INVALID_PARAMETER", "Cannot create a private session with yourself")
		}
		return client.ForwardRaw(c, http.MethodPost, "/api/v1/private-sessions", map[string]string{
			"X-Idempotency-Key": getIdempotencyKey(c),
		}, nil)
	}
}

// ---------- Non-Idempotent Storage & WS-Ticket Endpoints ----------

func handlePublicUploadPolicy(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		return client.ForwardRaw(c, http.MethodPost, "/api/v1/public-storage/upload-policy", nil, nil)
	}
}

func handlePrivateUploadPolicy(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		var peek struct {
			Type   string `json:"type"`
			TeamID ID     `json:"teamId"`
		}
		if err := json.Unmarshal(c.Body(), &peek); err != nil {
			return writeError(c, fiber.StatusBadRequest, "INVALID_JSON", "Invalid JSON request body")
		}

		extra := map[string]string{}
		uploadType := strings.ToUpper(strings.TrimSpace(peek.Type))
		if uploadType == "MESSAGE_FILE" || uploadType == "COMMENT_FILE" {
			if !peek.TeamID.ValidNumeric() {
				return writeError(c, fiber.StatusBadRequest, "INVALID_PARAMETER",
					"teamId is required for "+uploadType)
			}
			mbs, err := client.GetMyMembership(c.UserContext(), getTraceID(c), getUserID(c), peek.TeamID, false)
			if err != nil {
				return handleUpstreamError(c, err)
			}
			extra["X-Membership-Id"] = string(mbs.MembershipID)
		}

		return client.ForwardRaw(c, http.MethodPost, "/api/v1/private-storage/upload-policy", extra, nil)
	}
}

func handlePrivateDownloadURL(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		objectName := strings.TrimSpace(c.Query("objectName"))
		if objectName == "" {
			return writeError(c, fiber.StatusBadRequest, "INVALID_PARAMETER", "objectName query parameter is required")
		}

		extra := map[string]string{}
		if strings.HasPrefix(objectName, "channels/") || strings.HasPrefix(objectName, "posts/") {
			teamID := ID(strings.TrimSpace(c.Query("teamId")))
			if !teamID.ValidNumeric() {
				return writeError(c, fiber.StatusBadRequest, "INVALID_PARAMETER",
					"teamId query parameter is required for channel or post files")
			}
			mbs, err := client.GetMyMembership(c.UserContext(), getTraceID(c), getUserID(c), teamID, false)
			if err != nil {
				return handleUpstreamError(c, err)
			}
			extra["X-Membership-Id"] = string(mbs.MembershipID)
		}

		path := "/api/v1/private-storage/download-url?objectName=" + url.QueryEscape(objectName)
		return client.ForwardRaw(c, http.MethodGet, path, extra, nil)
	}
}

func handlePrivateBatchDownloadURLs(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		var peek struct {
			TeamID ID `json:"teamId"`
		}
		if len(c.Body()) > 0 {
			if err := json.Unmarshal(c.Body(), &peek); err != nil {
				return writeError(c, fiber.StatusBadRequest, "INVALID_JSON", "Invalid JSON request body")
			}
		}

		extra := map[string]string{}
		if strings.TrimSpace(string(peek.TeamID)) != "" {
			if !peek.TeamID.ValidNumeric() {
				return writeError(c, fiber.StatusBadRequest, "INVALID_PARAMETER", "Invalid teamId")
			}
			mbs, err := client.GetMyMembership(c.UserContext(), getTraceID(c), getUserID(c), peek.TeamID, false)
			if err != nil {
				return handleUpstreamError(c, err)
			}
			extra["X-Membership-Id"] = string(mbs.MembershipID)
		}

		return client.ForwardRaw(c, http.MethodPost, "/api/v1/private-storage/batch-download-urls", extra, nil)
	}
}

func handleWsTicket(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		return client.ForwardRaw(c, http.MethodPost, "/api/v1/ws-ticket", nil, nil)
	}
}
