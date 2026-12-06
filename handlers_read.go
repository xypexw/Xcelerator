package main

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/gofiber/fiber/v2"
	"golang.org/x/sync/errgroup"
)

const (
	pageSizeChannels   = 40
	pageSizeMessages   = 30
	pageSizePosts      = 40
	pageSizeComments   = 50
	pageSizeEvents     = 20
	pageSizeDMMessages = 50
)

func optionalCursorQuery(c *fiber.Ctx, keys ...string) (string, error) {
	for _, k := range keys {
		if raw := strings.TrimSpace(c.Query(k)); raw != "" {
			uid, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || uid <= 0 {
				return "", fmtError(fiber.StatusBadRequest, "INVALID_PARAMETER", "Invalid "+k)
			}
			return strconv.FormatInt(uid, 10), nil
		}
	}
	return "", nil
}

func appendQueryParam(path, key, val string) string {
	if val == "" {
		return path
	}
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	return path + sep + key + "=" + val
}

// R1: GET /bff/bootstrap
func handleBootstrap(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		ctx := c.UserContext()
		traceID := getTraceID(c)
		userID := getUserID(c)
		userHeader := map[string]string{"X-User-Id": string(userID)}

		var (
			meRaw       UpstreamUser
			memberships []UpstreamMembership
			sessions    []UpstreamPrivateSession
		)

		g1, g1ctx := errgroup.WithContext(ctx)
		g1.Go(func() error {
			return client.DoJSON(g1ctx, traceID, http.MethodGet, fmt.Sprintf("/api/v1/users/%s", userID), userHeader, nil, &meRaw)
		})
		g1.Go(func() error {
			return client.DoJSON(g1ctx, traceID, http.MethodGet, "/api/v1/users/me/memberships", userHeader, nil, &memberships)
		})
		g1.Go(func() error {
			return client.DoJSON(g1ctx, traceID, http.MethodGet, "/api/v1/users/me/private-sessions", userHeader, nil, &sessions)
		})
		if err := g1.Wait(); err != nil {
			return handleUpstreamError(c, err)
		}

		teamIDs := make([]ID, 0, len(memberships))
		for _, m := range memberships {
			teamIDs = append(teamIDs, m.TeamID)
		}
		partnerIDs := make([]ID, 0, len(sessions))
		for _, s := range sessions {
			partnerIDs = append(partnerIDs, s.PartnerID)
		}

		var (
			teamsMap map[ID]UpstreamTeam
			usersMap map[ID]UserProfile
		)
		g2, g2ctx := errgroup.WithContext(ctx)
		g2.Go(func() error {
			var err error
			teamsMap, err = FetchTeamsMap(g2ctx, client, traceID, userID, teamIDs)
			return err
		})
		g2.Go(func() error {
			usersMap = FetchUsersMap(g2ctx, client, traceID, userID, partnerIDs)
			return nil
		})
		if err := g2.Wait(); err != nil {
			return handleUpstreamError(c, err)
		}

		teams := make([]TeamSummary, 0, len(memberships))
		for _, m := range memberships {
			t, ok := teamsMap[m.TeamID]
			if !ok {
				continue
			}
			teams = append(teams, TeamSummary{
				TeamID:       t.TeamID,
				Name:         t.Name,
				Description:  t.Description,
				Status:       t.Status,
				Type:         t.Type,
				MembershipID: m.MembershipID,
				Role:         m.Role,
			})
		}

		sessionItems := make([]SessionItem, 0, len(sessions))
		for _, s := range sessions {
			sessionItems = append(sessionItems, SessionItem{
				PrivateSessionID: s.PrivateSessionID,
				Partner:          toUserSummary(usersMap, s.PartnerID),
			})
		}

		return c.JSON(BootstrapResponse{
			Me:              toUserProfile(meRaw, client.publicStorageBaseURL),
			Teams:           teams,
			PrivateSessions: sessionItems,
		})
	}
}

// R2: GET /bff/teams/:teamId/overview
func handleTeamOverview(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		ctx := c.UserContext()
		traceID := getTraceID(c)
		userID := getUserID(c)

		mbs, err := client.GetMyMembership(ctx, traceID, userID, teamID, false)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		includeMembers := !strings.EqualFold(strings.TrimSpace(c.Query("includeMembers")), "false")
		userHeader := map[string]string{"X-User-Id": string(userID)}
		mbsHeader := map[string]string{"X-User-Id": string(userID), "X-Membership-Id": string(mbs.MembershipID)}

		var (
			teams       []UpstreamTeam
			channels    []UpstreamChannel
			emojis      []UpstreamEmoji
			memberships []UpstreamMembership
		)

		g, gctx := errgroup.WithContext(ctx)
		g.Go(func() error {
			return client.DoJSON(gctx, traceID, http.MethodGet, fmt.Sprintf("/api/v1/teams?teamIds=%s", teamID), userHeader, nil, &teams)
		})
		g.Go(func() error {
			return client.DoJSON(gctx, traceID, http.MethodGet, fmt.Sprintf("/api/v1/teams/%s/channels", teamID), mbsHeader, nil, &channels)
		})
		g.Go(func() error {
			return client.DoJSON(gctx, traceID, http.MethodGet, fmt.Sprintf("/api/v1/teams/%s/emojis", teamID), userHeader, nil, &emojis)
		})
		if includeMembers {
			g.Go(func() error {
				return client.DoJSON(gctx, traceID, http.MethodGet, fmt.Sprintf("/api/v1/teams/%s/memberships", teamID), userHeader, nil, &memberships)
			})
		}
		if err := g.Wait(); err != nil {
			return handleUpstreamError(c, err)
		}
		if len(teams) == 0 {
			return writeError(c, fiber.StatusNotFound, "NOT_FOUND", "Team not found or deleted")
		}

		memberItems := make([]MemberItem, 0, len(memberships))
		if includeMembers && len(memberships) > 0 {
			uIDs := make([]ID, len(memberships))
			for i, m := range memberships {
				uIDs[i] = m.UserID
			}
			usersMap := FetchUsersMap(ctx, client, traceID, userID, uIDs)
			for _, m := range memberships {
				memberItems = append(memberItems, MemberItem{
					MembershipID: m.MembershipID,
					Role:         m.Role,
					User:         toUserSummary(usersMap, m.UserID),
				})
			}
		}

		emojiItems := make([]EmojiItem, len(emojis))
		for i, e := range emojis {
			emojiItems[i] = EmojiItem{
				EmojiName:  e.EmojiName,
				ObjectName: e.ObjectName,
				ImageURL:   resolvePublicURL(client.publicStorageBaseURL, e.ObjectName),
			}
		}

		return c.JSON(TeamOverviewResponse{
			Team: teams[0],
			MyMembership: MyMembershipSummary{
				MembershipID: mbs.MembershipID,
				Role:         mbs.Role,
			},
			Channels: buildPage(channels, pageSizeChannels, func(ch UpstreamChannel) ID { return ch.ChannelID }),
			Emojis:   emojiItems,
			Members:  memberItems,
			MemberCount: len(memberItems),
		})
	}
}

// R3: GET /bff/teams/:teamId/channels
func handleTeamChannels(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		cursor, err := optionalCursorQuery(c, "cursorId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		ctx := c.UserContext()
		traceID := getTraceID(c)
		userID := getUserID(c)

		mbs, err := client.GetMyMembership(ctx, traceID, userID, teamID, false)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		var channels []UpstreamChannel
		path := appendQueryParam(fmt.Sprintf("/api/v1/teams/%s/channels", teamID), "cursorId", cursor)
		err = client.DoJSON(ctx, traceID, http.MethodGet, path, map[string]string{
			"X-User-Id":       string(userID),
			"X-Membership-Id": string(mbs.MembershipID),
		}, nil, &channels)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		return c.JSON(buildPage(channels, pageSizeChannels, func(ch UpstreamChannel) ID { return ch.ChannelID }))
	}
}

// R4: GET /bff/teams/:teamId/channels/:channelId/messages
func handleChannelMessages(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		channelID, err := validateNumericParam(c, "channelId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		cursor, err := optionalCursorQuery(c, "cursorId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		ctx := c.UserContext()
		traceID := getTraceID(c)
		userID := getUserID(c)

		mbs, err := client.GetMyMembership(ctx, traceID, userID, teamID, false)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		var raw []UpstreamMessage
		path := appendQueryParam(fmt.Sprintf("/api/v1/channels/%s/messages", channelID), "cursorId", cursor)
		err = client.DoJSON(ctx, traceID, http.MethodGet, path, map[string]string{
			"X-User-Id":       string(userID),
			"X-Membership-Id": string(mbs.MembershipID),
		}, nil, &raw)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		hydrated := HydrateMessages(ctx, client, traceID, userID, mbs.MembershipID, "channels/"+string(channelID)+"/", raw)
		return c.JSON(buildPage(hydrated, pageSizeMessages, func(m HydratedMessage) ID { return m.MessageID }))
	}
}

// R5: GET /bff/teams/:teamId/posts
func handleTeamPosts(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		cursor, err := optionalCursorQuery(c, "cursorId", "cursorPostId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		ctx := c.UserContext()
		traceID := getTraceID(c)
		userID := getUserID(c)

		mbs, err := client.GetMyMembership(ctx, traceID, userID, teamID, false)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		var posts []UpstreamPost
		path := appendQueryParam(fmt.Sprintf("/api/v1/teams/%s/posts", teamID), "cursorPostId", cursor)
		err = client.DoJSON(ctx, traceID, http.MethodGet, path, map[string]string{
			"X-User-Id":       string(userID),
			"X-Membership-Id": string(mbs.MembershipID),
		}, nil, &posts)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		authorIDs := make([]ID, len(posts))
		for i, p := range posts {
			authorIDs[i] = p.CreateBy
		}
		usersMap := FetchUsersMap(ctx, client, traceID, userID, authorIDs)

		items := make([]HydratedPost, len(posts))
		for i, p := range posts {
			items[i] = HydratedPost{
				PostID:      p.PostID,
				Title:       p.Title,
				Description: p.Description,
				Status:      p.Status,
				CreatedAt:   p.CreateAt,
				UpdatedAt:   p.UpdateAt,
				Author:      toUserSummary(usersMap, p.CreateBy),
			}
		}

		return c.JSON(buildPage(items, pageSizePosts, func(p HydratedPost) ID { return p.PostID }))
	}
}

// R6: GET /bff/teams/:teamId/posts/:postId
func handlePostDetail(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		postID, err := validateNumericParam(c, "postId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		cursor, err := optionalCursorQuery(c, "cursorId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		ctx := c.UserContext()
		traceID := getTraceID(c)
		userID := getUserID(c)

		mbs, err := client.GetMyMembership(ctx, traceID, userID, teamID, false)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		var (
			post     UpstreamPost
			comments []UpstreamComment
		)
		g, gctx := errgroup.WithContext(ctx)
		g.Go(func() error {
			return client.DoJSON(gctx, traceID, http.MethodGet, fmt.Sprintf("/api/v1/teams/%s/posts/%s", teamID, postID), map[string]string{
				"X-User-Id":       string(userID),
				"X-Membership-Id": string(mbs.MembershipID),
			}, nil, &post)
		})
		g.Go(func() error {
			cmtPath := appendQueryParam(fmt.Sprintf("/api/v1/posts/%s/comments", postID), "cursorId", cursor)
			return client.DoJSON(gctx, traceID, http.MethodGet, cmtPath, map[string]string{
				"X-Team-Id":       string(teamID),
				"X-User-Id":       string(userID),
				"X-Membership-Id": string(mbs.MembershipID),
			}, nil, &comments)
		})
		if err := g.Wait(); err != nil {
			return handleUpstreamError(c, err)
		}

		hydratedComments, usersMap := HydrateComments(ctx, client, traceID, userID, mbs.MembershipID, postID, comments, post.CreateBy)

		return c.JSON(PostDetailResponse{
			Post: HydratedPost{
				PostID:      post.PostID,
				Title:       post.Title,
				Description: post.Description,
				Status:      post.Status,
				CreatedAt:   post.CreateAt,
				UpdatedAt:   post.UpdateAt,
				Author:      toUserSummary(usersMap, post.CreateBy),
			},
			Comments: buildPage(hydratedComments, pageSizeComments, func(cm HydratedComment) ID { return cm.CommentID }),
		})
	}
}

// R7: GET /bff/teams/:teamId/posts/:postId/comments
func handlePostComments(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		postID, err := validateNumericParam(c, "postId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		cursor, err := optionalCursorQuery(c, "cursorId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		ctx := c.UserContext()
		traceID := getTraceID(c)
		userID := getUserID(c)

		mbs, err := client.GetMyMembership(ctx, traceID, userID, teamID, false)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		var comments []UpstreamComment
		path := appendQueryParam(fmt.Sprintf("/api/v1/posts/%s/comments", postID), "cursorId", cursor)
		err = client.DoJSON(ctx, traceID, http.MethodGet, path, map[string]string{
			"X-Team-Id":       string(teamID),
			"X-User-Id":       string(userID),
			"X-Membership-Id": string(mbs.MembershipID),
		}, nil, &comments)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		hydrated, _ := HydrateComments(ctx, client, traceID, userID, mbs.MembershipID, postID, comments)
		return c.JSON(buildPage(hydrated, pageSizeComments, func(cm HydratedComment) ID { return cm.CommentID }))
	}
}

// R8: GET /bff/teams/:teamId/events
func handleTeamEvents(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		cursor, err := optionalCursorQuery(c, "cursorId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		ctx := c.UserContext()
		traceID := getTraceID(c)
		userID := getUserID(c)

		mbs, err := client.GetMyMembership(ctx, traceID, userID, teamID, false)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		var events []UpstreamEvent
		path := appendQueryParam(fmt.Sprintf("/api/v1/teams/%s/events", teamID), "cursorId", cursor)
		err = client.DoJSON(ctx, traceID, http.MethodGet, path, map[string]string{
			"X-User-Id":       string(userID),
			"X-Membership-Id": string(mbs.MembershipID),
		}, nil, &events)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		creatorIDs := make([]ID, len(events))
		for i, ev := range events {
			creatorIDs[i] = ev.CreateBy
		}
		usersMap := FetchUsersMap(ctx, client, traceID, userID, creatorIDs)

		items := make([]HydratedEvent, len(events))
		for i, ev := range events {
			items[i] = HydratedEvent{
				EventID:   ev.EventID,
				Title:     ev.Title,
				Content:   ev.Content,
				Status:    ev.Status,
				StartTime: ev.StartTime,
				EndTime:   ev.EndTime,
				CreatedAt: ev.CreateAt,
				Creator:   toUserSummary(usersMap, ev.CreateBy),
			}
		}

		return c.JSON(buildPage(items, pageSizeEvents, func(ev HydratedEvent) ID { return ev.EventID }))
	}
}

// R9: GET /bff/teams/:teamId/members
func handleTeamMembers(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		ctx := c.UserContext()
		traceID := getTraceID(c)
		userID := getUserID(c)

		// Enforce team membership before revealing roster (closes PeacockXTR ReadMembershipService IDOR).
		if _, err := client.GetMyMembership(ctx, traceID, userID, teamID, false); err != nil {
			return handleUpstreamError(c, err)
		}

		var memberships []UpstreamMembership
		err = client.DoJSON(ctx, traceID, http.MethodGet, fmt.Sprintf("/api/v1/teams/%s/memberships", teamID), map[string]string{
			"X-User-Id": string(userID),
		}, nil, &memberships)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		uIDs := make([]ID, len(memberships))
		for i, m := range memberships {
			uIDs[i] = m.UserID
		}
		usersMap := FetchUsersMap(ctx, client, traceID, userID, uIDs)

		items := make([]MemberItem, len(memberships))
		for i, m := range memberships {
			items[i] = MemberItem{
				MembershipID: m.MembershipID,
				Role:         m.Role,
				User:         toUserSummary(usersMap, m.UserID),
			}
		}

		return c.JSON(fiber.Map{
			"items": items,
			"total": len(items),
		})
	}
}

// R10: GET /bff/teams/:teamId/emojis
func handleTeamEmojis(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		teamID, err := validateNumericParam(c, "teamId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		var emojis []UpstreamEmoji
		err = client.DoJSON(c.UserContext(), getTraceID(c), http.MethodGet, fmt.Sprintf("/api/v1/teams/%s/emojis", teamID), map[string]string{
			"X-User-Id": string(getUserID(c)),
		}, nil, &emojis)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		items := make([]EmojiItem, len(emojis))
		for i, e := range emojis {
			items[i] = EmojiItem{
				EmojiName:  e.EmojiName,
				ObjectName: e.ObjectName,
				ImageURL:   resolvePublicURL(client.publicStorageBaseURL, e.ObjectName),
			}
		}
		return c.JSON(fiber.Map{"items": items})
	}
}

// R11a: GET /bff/dm/sessions
func handleDMSessions(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		ctx := c.UserContext()
		traceID := getTraceID(c)
		userID := getUserID(c)

		var sessions []UpstreamPrivateSession
		err := client.DoJSON(ctx, traceID, http.MethodGet, "/api/v1/users/me/private-sessions", map[string]string{
			"X-User-Id": string(userID),
		}, nil, &sessions)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		partnerIDs := make([]ID, len(sessions))
		for i, s := range sessions {
			partnerIDs[i] = s.PartnerID
		}
		usersMap := FetchUsersMap(ctx, client, traceID, userID, partnerIDs)

		items := make([]SessionItem, len(sessions))
		for i, s := range sessions {
			items[i] = SessionItem{
				PrivateSessionID: s.PrivateSessionID,
				Partner:          toUserSummary(usersMap, s.PartnerID),
			}
		}
		return c.JSON(fiber.Map{"items": items})
	}
}

// R11b: GET /bff/dm/sessions/with/:targetUserId
func handleDMSessionWith(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		targetUserID, err := validateNumericParam(c, "targetUserId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		ctx := c.UserContext()
		traceID := getTraceID(c)
		userID := getUserID(c)

		var session UpstreamPrivateSession
		err = client.DoJSON(ctx, traceID, http.MethodGet, fmt.Sprintf("/api/v1/users/me/private-sessions/with/%s", targetUserID), map[string]string{
			"X-User-Id": string(userID),
		}, nil, &session)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		usersMap := FetchUsersMap(ctx, client, traceID, userID, []ID{session.PartnerID})
		return c.JSON(SessionItem{
			PrivateSessionID: session.PrivateSessionID,
			Partner:          toUserSummary(usersMap, session.PartnerID),
		})
	}
}

// R12: GET /bff/dm/sessions/:sessionId/messages
func handleDMMessages(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		sessionID, err := validateNumericParam(c, "sessionId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		cursor, err := optionalCursorQuery(c, "cursorId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		ctx := c.UserContext()
		traceID := getTraceID(c)
		userID := getUserID(c)

		var raw []UpstreamMessage
		path := appendQueryParam(fmt.Sprintf("/api/v1/private-sessions/%s/messages", sessionID), "cursorId", cursor)
		err = client.DoJSON(ctx, traceID, http.MethodGet, path, map[string]string{
			"X-User-Id": string(userID),
		}, nil, &raw)
		if err != nil {
			return handleUpstreamError(c, err)
		}

		hydrated := HydrateMessages(ctx, client, traceID, userID, "", "sessions/"+string(sessionID)+"/", raw)
		return c.JSON(buildPage(hydrated, pageSizeDMMessages, func(m HydratedMessage) ID { return m.MessageID }))
	}
}

// R13a: GET /bff/users/me
func handleUserMe(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		userID := getUserID(c)
		var u UpstreamUser
		err := client.DoJSON(c.UserContext(), getTraceID(c), http.MethodGet, fmt.Sprintf("/api/v1/users/%s", userID), map[string]string{
			"X-User-Id": string(userID),
		}, nil, &u)
		if err != nil {
			return handleUpstreamError(c, err)
		}
		return c.JSON(toUserProfile(u, client.publicStorageBaseURL))
	}
}

// R13b: GET /bff/users/:userId
func handleUserByID(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		targetID, err := validateNumericParam(c, "userId")
		if err != nil {
			return handleUpstreamError(c, err)
		}
		var u UpstreamUser
		err = client.DoJSON(c.UserContext(), getTraceID(c), http.MethodGet, fmt.Sprintf("/api/v1/users/%s", targetID), map[string]string{
			"X-User-Id": string(getUserID(c)),
		}, nil, &u)
		if err != nil {
			return handleUpstreamError(c, err)
		}
		return c.JSON(toUserProfile(u, client.publicStorageBaseURL))
	}
}

// R13c: GET /bff/users?userIds=1,2,3
func handleUsersBulk(client *PeacockClient) fiber.Handler {
	return func(c *fiber.Ctx) error {
		raw := strings.TrimSpace(c.Query("userIds"))
		if raw == "" {
			return c.JSON(fiber.Map{"items": make([]UserProfile, 0)})
		}
		parts := strings.Split(raw, ",")
		reqIDs := make([]ID, 0, len(parts))
		for _, p := range parts {
			trimmed := strings.TrimSpace(p)
			if trimmed == "" {
				continue
			}
			uid, err := strconv.ParseInt(trimmed, 10, 64)
			if err != nil || uid <= 0 {
				return writeError(c, fiber.StatusBadRequest, "INVALID_PARAMETER", "Invalid userIds value")
			}
			reqIDs = append(reqIDs, ID(strconv.FormatInt(uid, 10)))
		}
		uniqueIDs := dedupIDs(reqIDs)
		usersMap := FetchUsersMap(c.UserContext(), client, getTraceID(c), getUserID(c), uniqueIDs)
		items := make([]UserProfile, 0, len(uniqueIDs))
		for _, id := range uniqueIDs {
			if u, ok := usersMap[id]; ok {
				items = append(items, u)
			}
		}
		return c.JSON(fiber.Map{"items": items})
	}
}
