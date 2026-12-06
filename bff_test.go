package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
)

type recordedCall struct {
	Method string
	Path   string
	Query  string
	Header http.Header
	Body   string
}

type testHandler func(w http.ResponseWriter, r *http.Request, body []byte)

func newMockBackend(t *testing.T, fn testHandler) (*httptest.Server, *[]recordedCall) {
	t.Helper()
	var mu sync.Mutex
	calls := make([]recordedCall, 0)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		calls = append(calls, recordedCall{
			Method: r.Method,
			Path:   r.URL.Path,
			Query:  r.URL.RawQuery,
			Header: r.Header.Clone(),
			Body:   string(b),
		})
		mu.Unlock()
		fn(w, r, b)
	}))
	t.Cleanup(srv.Close)
	return srv, &calls
}

func newTestBFF(backendURL, secret string) *fiber.App {
	cfg := Config{
		Port:                 "8081",
		BackendURL:           backendURL,
		PublicStorageBaseURL: "",
		GatewaySecret:        secret,
		MembershipCacheTTL:   0,
		UpstreamTimeout:      5 * time.Second,
	}
	return buildApp(cfg, NewPeacockClient(cfg))
}

func doBFFReq(t *testing.T, app *fiber.App, method, target, body string, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, reader)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := app.Test(req, 5000)
	if err != nil {
		t.Fatalf("app.Test(%s %s) failed: %v", method, target, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, b
}

func TestSnowflakeIDAndPublicURLResolution(t *testing.T) {
	srv, _ := newMockBackend(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/users/359257365121454080":
			// Notice raw JSON number > JS Number.MAX_SAFE_INTEGER
			_, _ = w.Write([]byte(`{"userId":359257365121454080,"userName":"marcus","firstName":"Marcus","lastName":"Chen","fullName":"Marcus Chen","email":"m@p.io","status":"ACTIVE","avatarUrl":"default_avatar","bio":"hi","createAt":"2026-01-01T00:00:00","online":true}`))
		case "/api/v1/teams/100/emojis":
			_, _ = w.Write([]byte(`[{"emojiName":"rocket","objectName":"deploy_rocket"},{"emojiName":"custom","objectName":"emojis/100/abc.webp"}]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	app := newTestBFF(srv.URL, "gw-sec")
	headers := map[string]string{
		"X-User-Id":        "359257365121454080",
		"X-Gateway-Secret": "gw-sec",
	}

	resp, body := doBFFReq(t, app, http.MethodGet, "/bff/users/me", "", headers)
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, body)
	}
	if !bytes.Contains(body, []byte(`"userId":"359257365121454080"`)) {
		t.Fatalf("expected Snowflake userId serialized as exact JSON string, got: %s", body)
	}
	if !bytes.Contains(body, []byte(`"avatarUrl":"/peacock-bucket-public/default_avatar.webp"`)) {
		t.Fatalf("expected resolved seed avatarUrl, got: %s", body)
	}

	resp2, body2 := doBFFReq(t, app, http.MethodGet, "/bff/teams/100/emojis", "", headers)
	if resp2.StatusCode != 200 {
		t.Fatalf("expected 200, got %d: %s", resp2.StatusCode, body2)
	}
	if !bytes.Contains(body2, []byte(`"imageUrl":"/peacock-bucket-public/deploy_rocket.webp"`)) ||
		!bytes.Contains(body2, []byte(`"imageUrl":"/peacock-bucket-public/emojis/100/abc.webp"`)) {
		t.Fatalf("expected resolved emoji imageUrls, got: %s", body2)
	}
}

func TestBootstrapAggregation(t *testing.T) {
	srv, _ := newMockBackend(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/users/10":
			_, _ = w.Write([]byte(`{"userId":10,"userName":"alice","firstName":"Alice","lastName":"Vo","fullName":"Alice Vo","email":"alice@test.io","status":"ACTIVE","avatarUrl":"avatars/10/p.webp","online":true}`))
		case "/api/v1/users/me/memberships":
			_, _ = w.Write([]byte(`[{"membershipId":900,"userId":10,"teamId":100,"role":"OWNER"},{"membershipId":901,"userId":10,"teamId":101,"role":"MEMBER"}]`))
		case "/api/v1/users/me/private-sessions":
			_, _ = w.Write([]byte(`[{"privateSessionId":500,"partnerId":20}]`))
		case "/api/v1/teams":
			// Team 101 is omitted (soft-deleted in PeacockXTR)
			_, _ = w.Write([]byte(`[{"teamId":100,"name":"Engineering","description":"Core","status":"DEFAULT","type":"PUBLIC"}]`))
		case "/api/v1/users":
			_, _ = w.Write([]byte(`[{"userId":20,"userName":"bob","fullName":"Bob Le","avatarUrl":"default_avatar","online":true}]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	app := newTestBFF(srv.URL, "")
	resp, body := doBFFReq(t, app, http.MethodGet, "/bff/bootstrap", "", map[string]string{"X-User-Id": "10"})
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, body)
	}

	var out BootstrapResponse
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if out.Me.UserID != "10" || out.Me.Email != "alice@test.io" || out.Me.AvatarURL != "/peacock-bucket-public/avatars/10/p.webp" {
		t.Fatalf("unexpected Me: %+v", out.Me)
	}
	if len(out.Teams) != 1 || out.Teams[0].TeamID != "100" || out.Teams[0].MembershipID != "900" || out.Teams[0].Role != "OWNER" {
		t.Fatalf("unexpected Teams: %+v", out.Teams)
	}
	if len(out.PrivateSessions) != 1 || out.PrivateSessions[0].PrivateSessionID != "500" ||
		out.PrivateSessions[0].Partner.UserID != "20" || !out.PrivateSessions[0].Partner.Online {
		t.Fatalf("unexpected PrivateSessions: %+v", out.PrivateSessions)
	}
}

func TestTeamOverviewAndPostDetail(t *testing.T) {
	srv, calls := newMockBackend(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/teams/100/memberships/me":
			_, _ = w.Write([]byte(`{"membershipId":900,"userId":10,"teamId":100,"role":"OWNER"}`))
		case "/api/v1/teams":
			_, _ = w.Write([]byte(`[{"teamId":100,"name":"Eng","description":"Core","status":"DEFAULT","type":"PRIVATE"}]`))
		case "/api/v1/teams/100/channels":
			_, _ = w.Write([]byte(`[{"channelId":"200","name":"general","description":"hi","status":"DEFAULT","createBy":10}]`))
		case "/api/v1/teams/100/emojis":
			_, _ = w.Write([]byte(`[{"emojiName":"fire","objectName":"fire_emoji"}]`))
		case "/api/v1/teams/100/memberships":
			_, _ = w.Write([]byte(`[{"membershipId":900,"userId":10,"teamId":100,"role":"OWNER"}]`))
		case "/api/v1/teams/100/posts":
			if r.URL.Query().Get("cursorPostId") != "555" {
				t.Errorf("expected cursorPostId=555, got %q", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte(`[{"postId":"700","title":"Hello","description":"World","status":"DEFAULT","createAt":"2026-01-01T10:00:00","updateAt":"2026-01-01T10:00:00","createBy":"10"}]`))
		case "/api/v1/teams/100/posts/700":
			_, _ = w.Write([]byte(`{"postId":"700","title":"Hello","description":"World","status":"DEFAULT","createAt":"2026-01-01T10:00:00","updateAt":"2026-01-01T10:00:00","createBy":"10"}`))
		case "/api/v1/posts/700/comments":
			if r.Header.Get("X-Team-Id") != "100" || r.Header.Get("X-Membership-Id") != "900" {
				t.Errorf("missing X-Team-Id or X-Membership-Id on comments call")
			}
			_, _ = w.Write([]byte(`[{"commentId":"801","senderId":"20","content":"{\"type\":\"pdf\",\"contentPayload\":\"doc\",\"fileKey\":\"posts/700/u_doc.pdf\",\"fileName\":\"doc.pdf\",\"mimeType\":\"application/pdf\",\"fileSize\":123}","createdAt":"2026-01-02T00:00:00","status":"DEFAULT"}]`))
		case "/api/v1/users":
			_, _ = w.Write([]byte(`[{"userId":10,"userName":"alice","fullName":"Alice","avatarUrl":"default_avatar"},{"userId":20,"userName":"bob","fullName":"Bob","avatarUrl":"default_avatar"}]`))
		case "/api/v1/private-storage/batch-download-urls":
			_, _ = w.Write([]byte(`{"posts/700/u_doc.pdf":"/peacock-bucket-private/posts/700/u_doc.pdf?sig=1"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	app := newTestBFF(srv.URL, "")
	headers := map[string]string{"X-User-Id": "10"}

	resp, body := doBFFReq(t, app, http.MethodGet, "/bff/teams/100/overview", "", headers)
	if resp.StatusCode != 200 {
		t.Fatalf("overview status=%d body=%s", resp.StatusCode, body)
	}
	var ov TeamOverviewResponse
	_ = json.Unmarshal(body, &ov)
	if ov.Team.TeamID != "100" || ov.MemberCount != 1 || len(ov.Channels.Items) != 1 || ov.Emojis[0].ImageURL != "/peacock-bucket-public/fire_emoji.webp" {
		t.Fatalf("unexpected overview: %+v", ov)
	}

	respP, bodyP := doBFFReq(t, app, http.MethodGet, "/bff/teams/100/posts?cursorId=555", "", headers)
	if respP.StatusCode != 200 || !bytes.Contains(bodyP, []byte(`"userName":"alice"`)) {
		t.Fatalf("posts failed status=%d body=%s", respP.StatusCode, bodyP)
	}

	respD, bodyD := doBFFReq(t, app, http.MethodGet, "/bff/teams/100/posts/700?cursorId=888", "", headers)
	if respD.StatusCode != 200 {
		t.Fatalf("post detail status=%d body=%s", respD.StatusCode, bodyD)
	}
	var pd PostDetailResponse
	_ = json.Unmarshal(bodyD, &pd)
	if pd.Post.Author.UserName != "alice" || len(pd.Comments.Items) != 1 {
		t.Fatalf("unexpected post detail: %+v", pd)
	}
	c0 := pd.Comments.Items[0]
	if c0.CreatedAt != "2026-01-02T00:00:00" || c0.Sender.UserName != "bob" || c0.Attachment == nil ||
		c0.Attachment.DownloadURL != "/peacock-bucket-private/posts/700/u_doc.pdf?sig=1" {
		t.Fatalf("unexpected comment hydration: %+v", c0)
	}
	_ = calls
}

func TestChannelMessagesHydrationPoisonGuardAndDegrade(t *testing.T) {
	failSecondary := false
	var signedBatchKeys []string

	srv, _ := newMockBackend(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/teams/100/memberships/me":
			_, _ = w.Write([]byte(`{"membershipId":901,"userId":10,"teamId":100,"role":"MEMBER"}`))
		case "/api/v1/channels/200/messages":
			_, _ = w.Write([]byte(`[
				{"messageId":"1","senderId":"10","content":"{\"type\":\"pdf\",\"contentPayload\":\"spec\",\"fileKey\":\"channels/200/a_spec.pdf\",\"fileName\":\"spec.pdf\",\"mimeType\":\"application/pdf\",\"fileSize\":100}","createAt":"2026-01-01T10:00:00","status":"DEFAULT","replyToId":"0","replyContent":"{\"type\":\"image\",\"contentPayload\":\"pic\",\"fileKey\":\"channels/200/r_pic.png\",\"fileName\":\"pic.png\",\"mimeType\":\"image/png\",\"fileSize\":50}","replierId":"20"},
				{"messageId":"2","senderId":"20","content":"{\"type\":\"pdf\",\"contentPayload\":\"evil\",\"fileKey\":\"channels/999/secret.pdf\",\"fileName\":\"secret.pdf\"}","createAt":"2026-01-01T10:01:00","status":"DEFAULT"},
				{"messageId":"3","senderId":"10","content":"{\"type\":\"pdf\",\"contentPayload\":\"del\",\"fileKey\":\"channels/200/deleted.pdf\"}","createAt":"2026-01-01T10:02:00","status":"DELETED"}
			]`))
		case "/api/v1/users":
			if failSecondary {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_, _ = w.Write([]byte(`[{"userId":10,"userName":"alice","fullName":"Alice","avatarUrl":"default_avatar"},{"userId":20,"userName":"bob","fullName":"Bob","avatarUrl":"default_avatar"}]`))
		case "/api/v1/private-storage/batch-download-urls":
			if failSecondary {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			var req struct {
				ObjectNames []string `json:"objectNames"`
			}
			_ = json.Unmarshal(body, &req)
			signedBatchKeys = req.ObjectNames
			_, _ = w.Write([]byte(`{"channels/200/a_spec.pdf":"/peacock-bucket-private/channels/200/a_spec.pdf?s=1","channels/200/r_pic.png":"/peacock-bucket-private/channels/200/r_pic.png?s=2"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	app := newTestBFF(srv.URL, "")
	headers := map[string]string{"X-User-Id": "10"}

	// 1. Normal hydration + poisoned key filtering
	resp, body := doBFFReq(t, app, http.MethodGet, "/bff/teams/100/channels/200/messages", "", headers)
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, body)
	}
	if len(signedBatchKeys) != 2 || signedBatchKeys[0] != "channels/200/a_spec.pdf" || signedBatchKeys[1] != "channels/200/r_pic.png" {
		t.Fatalf("poisoned or deleted keys leaked into batch-download-urls: %+v", signedBatchKeys)
	}
	var page Page[HydratedMessage]
	_ = json.Unmarshal(body, &page)
	if len(page.Items) != 3 {
		t.Fatalf("expected 3 messages, got %d", len(page.Items))
	}
	if page.Items[0].Attachment.DownloadURL == "" || page.Items[0].Reply.Attachment.DownloadURL == "" || page.Items[0].Reply.Sender.UserName != "bob" {
		t.Fatalf("expected full hydration on message 0: %+v", page.Items[0])
	}
	if page.Items[1].Attachment == nil || page.Items[1].Attachment.DownloadURL != "" {
		t.Fatalf("expected cross-channel attachment not to be signed: %+v", page.Items[1].Attachment)
	}
	if page.Items[2].Attachment != nil {
		t.Fatalf("expected DELETED message not to parse attachment")
	}

	// 2. Graceful degradation when secondary services fail with 500
	failSecondary = true
	resp2, body2 := doBFFReq(t, app, http.MethodGet, "/bff/teams/100/channels/200/messages", "", headers)
	if resp2.StatusCode != 200 {
		t.Fatalf("expected graceful 200 when enrichment fails, got %d: %s", resp2.StatusCode, body2)
	}
	var degraded Page[HydratedMessage]
	_ = json.Unmarshal(body2, &degraded)
	if degraded.Items[0].Sender.UserName != "Unknown" || degraded.Items[0].Attachment.DownloadURL != "" {
		t.Fatalf("expected fallback sender and empty downloadUrl on degradation: %+v", degraded.Items[0])
	}
}

func TestBatchChunkingOver100(t *testing.T) {
	var userBatchSizes []int
	var mu sync.Mutex

	srv, _ := newMockBackend(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/teams/100/memberships/me":
			_, _ = w.Write([]byte(`{"membershipId":900,"userId":1,"teamId":100,"role":"OWNER"}`))
		case "/api/v1/teams/100/memberships":
			mbs := make([]map[string]any, 125)
			for i := 0; i < 125; i++ {
				mbs[i] = map[string]any{"membershipId": 1000 + i, "userId": i + 1, "teamId": 100, "role": "MEMBER"}
			}
			_ = json.NewEncoder(w).Encode(mbs)
		case "/api/v1/users":
			ids := strings.Split(r.URL.Query().Get("userIds"), ",")
			mu.Lock()
			userBatchSizes = append(userBatchSizes, len(ids))
			mu.Unlock()
			users := make([]map[string]any, 0, len(ids))
			for _, idStr := range ids {
				users = append(users, map[string]any{
					"userId":   idStr,
					"userName": "u" + idStr,
					"fullName": "User " + idStr,
				})
			}
			_ = json.NewEncoder(w).Encode(users)
		}
	})

	app := newTestBFF(srv.URL, "")
	resp, body := doBFFReq(t, app, http.MethodGet, "/bff/teams/100/members", "", map[string]string{"X-User-Id": "1"})
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, body)
	}
	var out struct {
		Items []MemberItem `json:"items"`
		Total int          `json:"total"`
	}
	_ = json.Unmarshal(body, &out)
	if out.Total != 125 || len(out.Items) != 125 {
		t.Fatalf("expected 125 members, got total=%d len=%d", out.Total, len(out.Items))
	}
	if len(userBatchSizes) != 2 || (userBatchSizes[0]+userBatchSizes[1]) != 125 {
		t.Fatalf("expected 2 chunked user requests totaling 125, got: %+v", userBatchSizes)
	}
}

func TestSecurityAndHeaderGuards(t *testing.T) {
	callerRole := "ADMIN"
	var lastUpstreamHeaders http.Header

	srv, _ := newMockBackend(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		lastUpstreamHeaders = r.Header.Clone()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v1/teams/100/memberships/me":
			_, _ = w.Write([]byte(fmt.Sprintf(`{"membershipId":901,"userId":10,"teamId":100,"role":%q}`, callerRole)))
		case r.URL.Path == "/api/v1/teams/100/memberships" && r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`[{"membershipId":900,"userId":1,"teamId":100,"role":"OWNER"},{"membershipId":901,"userId":10,"teamId":100,"role":"ADMIN"},{"membershipId":902,"userId":20,"teamId":100,"role":"MEMBER"}]`))
		case r.URL.Path == "/api/v1/teams/100/memberships" && r.Method == http.MethodPost:
			w.WriteHeader(http.StatusCreated)
		case strings.HasPrefix(r.URL.Path, "/api/v1/teams/100/"):
			w.WriteHeader(http.StatusOK)
		case r.URL.Path == "/api/v1/teams/100" && r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
		}
	})

	app := newTestBFF(srv.URL, "secret-123")
	idem := "550e8400-e29b-41d4-a716-446655440000"

	// 1. Missing/wrong gateway secret -> 401
	resp, _ := doBFFReq(t, app, http.MethodGet, "/bff/users/me", "", map[string]string{"X-User-Id": "10"})
	if resp.StatusCode != 401 {
		t.Fatalf("expected 401 for missing X-Gateway-Secret, got %d", resp.StatusCode)
	}

	// 2. Spoofed X-Membership-Id / X-User-Role overridden by resolved membership
	baseHeaders := map[string]string{
		"X-User-Id":        "10",
		"X-Gateway-Secret": "secret-123",
		"Idempotency":      idem,
		"X-Membership-Id":  "999999",
		"X-User-Role":      "OWNER",
	}
	resp, _ = doBFFReq(t, app, http.MethodPost, "/bff/teams/100/channels", `{"name":"dev"}`, baseHeaders)
	if resp.StatusCode != 200 || lastUpstreamHeaders.Get("X-Membership-Id") != "901" {
		t.Fatalf("expected resolved X-Membership-Id=901, got status=%d mbs=%s", resp.StatusCode, lastUpstreamHeaders.Get("X-Membership-Id"))
	}
	resp, _ = doBFFReq(t, app, http.MethodDelete, "/bff/teams/100", "", baseHeaders)
	if resp.StatusCode != 200 || lastUpstreamHeaders.Get("X-User-Role") != "ADMIN" {
		t.Fatalf("expected resolved X-User-Role=ADMIN, got status=%d role=%s", resp.StatusCode, lastUpstreamHeaders.Get("X-User-Role"))
	}

	// 3. Add member guards: MEMBER rejected 403, role OWNER rejected 400, ADMIN adding MEMBER succeeds 201
	callerRole = "MEMBER"
	resp, _ = doBFFReq(t, app, http.MethodPost, "/bff/teams/100/members", `{"targetUserId":"30","role":"MEMBER"}`, baseHeaders)
	if resp.StatusCode != 403 {
		t.Fatalf("expected 403 when MEMBER tries to add member, got %d", resp.StatusCode)
	}
	callerRole = "ADMIN"
	resp, _ = doBFFReq(t, app, http.MethodPost, "/bff/teams/100/members", `{"targetUserId":"30","role":"OWNER"}`, baseHeaders)
	if resp.StatusCode != 400 {
		t.Fatalf("expected 400 when assigning OWNER role, got %d", resp.StatusCode)
	}
	resp, _ = doBFFReq(t, app, http.MethodPost, "/bff/teams/100/members", `{"targetUserId":"30","role":"MEMBER"}`, baseHeaders)
	if resp.StatusCode != 201 {
		t.Fatalf("expected 201 when ADMIN adds MEMBER, got %d", resp.StatusCode)
	}

	// 4. Cross-team member IDOR & OWNER protection on PUT/DELETE
	resp, _ = doBFFReq(t, app, http.MethodPut, "/bff/teams/100/members/88888", `{"role":"ADMIN"}`, baseHeaders)
	if resp.StatusCode != 404 {
		t.Fatalf("expected 404 for cross-team membership PUT, got %d", resp.StatusCode)
	}
	resp, _ = doBFFReq(t, app, http.MethodPut, "/bff/teams/100/members/900", `{"role":"READER"}`, baseHeaders)
	if resp.StatusCode != 403 {
		t.Fatalf("expected 403 when trying to modify OWNER role, got %d", resp.StatusCode)
	}
	resp, _ = doBFFReq(t, app, http.MethodDelete, "/bff/teams/100/members/900", "", baseHeaders)
	if resp.StatusCode != 403 {
		t.Fatalf("expected 403 when ADMIN tries to kick OWNER, got %d", resp.StatusCode)
	}
	resp, _ = doBFFReq(t, app, http.MethodDelete, "/bff/teams/100/members/99999", "", baseHeaders)
	if resp.StatusCode != 404 {
		t.Fatalf("expected 404 for cross-team membership DELETE, got %d", resp.StatusCode)
	}

	// 5. Self-DM blocked
	resp, _ = doBFFReq(t, app, http.MethodPost, "/bff/dm/sessions", `{"targetUserId":"10"}`, baseHeaders)
	if resp.StatusCode != 400 {
		t.Fatalf("expected 400 for self-DM, got %d", resp.StatusCode)
	}
}

func TestStorageWsTicketIdempotencyAndTraceId(t *testing.T) {
	var seenHeaders http.Header
	upstreamHits := 0

	srv, _ := newMockBackend(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		upstreamHits++
		seenHeaders = r.Header.Clone()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/teams/100/memberships/me":
			_, _ = w.Write([]byte(`{"membershipId":901,"userId":10,"teamId":100,"role":"MEMBER"}`))
		case "/api/v1/private-storage/upload-policy":
			_, _ = w.Write([]byte(`{"uploadUrl":"/peacock-bucket-private","fields":{"key":"channels/200/f.pdf"}}`))
		case "/api/v1/ws-ticket":
			_, _ = w.Write([]byte(`{"ticket":"t-1","expiresInSeconds":30}`))
		case "/api/v1/teams":
			w.WriteHeader(http.StatusCreated)
		}
	})

	app := newTestBFF(srv.URL, "")
	headers := map[string]string{
		"X-User-Id":  "10",
		"X-Trace-Id": "trace-abc-123",
	}

	// 1. Storage upload-policy WITHOUT Idempotency header succeeds & auto-injects X-Membership-Id
	resp, _ := doBFFReq(t, app, http.MethodPost, "/bff/storage/private/upload-policy",
		`{"type":"MESSAGE_FILE","teamId":"100","channelId":200,"fileName":"a.pdf","contentType":"application/pdf"}`, headers)
	if resp.StatusCode != 200 || seenHeaders.Get("X-Membership-Id") != "901" || resp.Header.Get("X-Trace-Id") != "trace-abc-123" {
		t.Fatalf("unexpected upload-policy result status=%d mbs=%s trace=%s",
			resp.StatusCode, seenHeaders.Get("X-Membership-Id"), resp.Header.Get("X-Trace-Id"))
	}

	// 2. WS-Ticket WITHOUT Idempotency header succeeds
	resp, _ = doBFFReq(t, app, http.MethodPost, "/bff/ws-ticket", "", headers)
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200 for ws-ticket without Idempotency, got %d", resp.StatusCode)
	}

	// 3. Write route missing Idempotency rejected locally with 400 (does not hit upstream)
	beforeHits := upstreamHits
	resp, body := doBFFReq(t, app, http.MethodPost, "/bff/teams", `{"name":"T"}`, headers)
	if resp.StatusCode != 400 || !bytes.Contains(body, []byte("MISSING_IDEMPOTENCY_KEY")) || upstreamHits != beforeHits {
		t.Fatalf("expected local 400 MISSING_IDEMPOTENCY_KEY, got status=%d hitsDelta=%d body=%s",
			resp.StatusCode, upstreamHits-beforeHits, body)
	}

	// 4. Write route with Idempotency header transforms to X-Idempotency-Key & propagates X-Trace-Id
	headers["Idempotency"] = "550e8400-e29b-41d4-a716-446655440000"
	resp, _ = doBFFReq(t, app, http.MethodPost, "/bff/teams", `{"name":"T"}`, headers)
	if resp.StatusCode != 201 ||
		seenHeaders.Get("X-Idempotency-Key") != "550e8400-e29b-41d4-a716-446655440000" ||
		seenHeaders.Get("X-Trace-Id") != "trace-abc-123" {
		t.Fatalf("expected 201 with propagated headers, got status=%d ik=%s trace=%s",
			resp.StatusCode, seenHeaders.Get("X-Idempotency-Key"), seenHeaders.Get("X-Trace-Id"))
	}
}

func TestMembershipCacheAndEviction(t *testing.T) {
	mbsHits := 0
	srv, _ := newMockBackend(t, func(w http.ResponseWriter, r *http.Request, _ []byte) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v1/teams/100/memberships/me":
			mbsHits++
			_, _ = w.Write([]byte(`{"membershipId":900,"userId":10,"teamId":100,"role":"OWNER"}`))
		case r.URL.Path == "/api/v1/teams/100/channels":
			_, _ = w.Write([]byte(`[]`))
		case r.URL.Path == "/api/v1/teams/100" && r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusOK)
		}
	})

	cfg := Config{
		Port:               "8081",
		BackendURL:         srv.URL,
		MembershipCacheTTL: 15 * time.Second,
		UpstreamTimeout:    5 * time.Second,
	}
	app := buildApp(cfg, NewPeacockClient(cfg))
	headers := map[string]string{
		"X-User-Id":   "10",
		"Idempotency": "550e8400-e29b-41d4-a716-446655440000",
	}

	// Two channel reads should hit /memberships/me only once due to 15s cache
	_, _ = doBFFReq(t, app, http.MethodGet, "/bff/teams/100/channels", "", headers)
	_, _ = doBFFReq(t, app, http.MethodGet, "/bff/teams/100/channels", "", headers)
	if mbsHits != 1 {
		t.Fatalf("expected 1 /memberships/me hit from cache, got %d", mbsHits)
	}

	// Delete team fetches fresh /memberships/me (hit 2) and evicts cache; next read fetches fresh (hit 3)
	resp, _ := doBFFReq(t, app, http.MethodDelete, "/bff/teams/100", "", headers)
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200 on delete team, got %d", resp.StatusCode)
	}
	_, _ = doBFFReq(t, app, http.MethodGet, "/bff/teams/100/channels", "", headers)
	if mbsHits != 3 {
		t.Fatalf("expected 3 /memberships/me hits after fresh check + eviction, got %d", mbsHits)
	}
}
