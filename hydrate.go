package main

import (
	"context"
	"log"
	"net/http"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"
)

const maxBatchSize = 100

func dedupIDs(ids []ID) []ID {
	if len(ids) == 0 {
		return nil
	}
	seen := make(map[ID]struct{}, len(ids))
	out := make([]ID, 0, len(ids))
	for _, id := range ids {
		if !id.ValidNumeric() {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func chunkSlice[T any](items []T, size int) [][]T {
	if len(items) == 0 || size <= 0 {
		return nil
	}
	chunks := make([][]T, 0, (len(items)+size-1)/size)
	for i := 0; i < len(items); i += size {
		end := i + size
		if end > len(items) {
			end = len(items)
		}
		chunks = append(chunks, items[i:end])
	}
	return chunks
}

func joinIDs(ids []ID) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = string(id)
	}
	return strings.Join(parts, ",")
}

// FetchUsersMap fetches user profiles in chunks of 100 in parallel.
// Secondary failures degrade gracefully (logged and omitted) so primary feeds stay up.
func FetchUsersMap(
	ctx context.Context,
	client *PeacockClient,
	traceID string,
	requesterID ID,
	ids []ID,
) map[ID]UserProfile {
	unique := dedupIDs(ids)
	out := make(map[ID]UserProfile, len(unique))
	if len(unique) == 0 {
		return out
	}

	var mu sync.Mutex
	g, gctx := errgroup.WithContext(ctx)
	for _, chunk := range chunkSlice(unique, maxBatchSize) {
		chunk := chunk
		g.Go(func() error {
			var users []UpstreamUser
			path := "/api/v1/users?userIds=" + joinIDs(chunk)
			err := client.DoJSON(gctx, traceID, http.MethodGet, path, map[string]string{
				"X-User-Id": string(requesterID),
			}, nil, &users)
			if err != nil {
				log.Printf("[WARN] traceId=%s fetch users chunk failed: %v", traceID, err)
				return nil
			}
			mu.Lock()
			for _, u := range users {
				out[u.UserID] = toUserProfile(u, client.publicStorageBaseURL)
			}
			mu.Unlock()
			return nil
		})
	}
	_ = g.Wait()
	return out
}

// FetchTeamsMap fetches teams in chunks of 100 in parallel.
// Primary callers surface errors since team metadata is core to bootstrap.
func FetchTeamsMap(
	ctx context.Context,
	client *PeacockClient,
	traceID string,
	requesterID ID,
	ids []ID,
) (map[ID]UpstreamTeam, error) {
	unique := dedupIDs(ids)
	out := make(map[ID]UpstreamTeam, len(unique))
	if len(unique) == 0 {
		return out, nil
	}

	var mu sync.Mutex
	g, gctx := errgroup.WithContext(ctx)
	for _, chunk := range chunkSlice(unique, maxBatchSize) {
		chunk := chunk
		g.Go(func() error {
			var teams []UpstreamTeam
			path := "/api/v1/teams?teamIds=" + joinIDs(chunk)
			if err := client.DoJSON(gctx, traceID, http.MethodGet, path, map[string]string{
				"X-User-Id": string(requesterID),
			}, nil, &teams); err != nil {
				return err
			}
			mu.Lock()
			for _, t := range teams {
				out[t.TeamID] = t
			}
			mu.Unlock()
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return out, nil
}

// SignPrivateKeys filters keys strictly to allowedPrefix (preventing cross-scope poisoned batches)
// and fetches presigned GET URLs in parallel chunks of 100, degrading gracefully on failure.
func SignPrivateKeys(
	ctx context.Context,
	client *PeacockClient,
	traceID string,
	requesterID ID,
	membershipID ID,
	allowedPrefix string,
	keys []string,
) map[string]string {
	out := make(map[string]string)
	if len(keys) == 0 || allowedPrefix == "" {
		return out
	}

	seen := make(map[string]struct{}, len(keys))
	valid := make([]string, 0, len(keys))
	for _, raw := range keys {
		k := strings.TrimSpace(raw)
		if k == "" || !strings.HasPrefix(k, allowedPrefix) || len(k) <= len(allowedPrefix) {
			continue
		}
		if strings.Contains(k, "..") || strings.Contains(k, "\\") {
			continue
		}
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		valid = append(valid, k)
	}
	if len(valid) == 0 {
		return out
	}

	headers := map[string]string{"X-User-Id": string(requesterID)}
	if membershipID != "" {
		headers["X-Membership-Id"] = string(membershipID)
	}

	var mu sync.Mutex
	g, gctx := errgroup.WithContext(ctx)
	for _, chunk := range chunkSlice(valid, maxBatchSize) {
		chunk := chunk
		g.Go(func() error {
			var signed map[string]string
			reqBody := map[string][]string{"objectNames": chunk}
			err := client.DoJSON(gctx, traceID, http.MethodPost, "/api/v1/private-storage/batch-download-urls", headers, reqBody, &signed)
			if err != nil {
				log.Printf("[WARN] traceId=%s batch-download-urls failed: %v", traceID, err)
				return nil
			}
			mu.Lock()
			for k, v := range signed {
				out[k] = v
			}
			mu.Unlock()
			return nil
		})
	}
	_ = g.Wait()
	return out
}

func hydrateUsersAndKeys(
	ctx context.Context,
	client *PeacockClient,
	traceID string,
	requesterID ID,
	membershipID ID,
	scopePrefix string,
	userIDs []ID,
	fileKeys []string,
) (map[ID]UserProfile, map[string]string) {
	var usersMap map[ID]UserProfile
	var urlMap map[string]string

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		usersMap = FetchUsersMap(gctx, client, traceID, requesterID, userIDs)
		return nil
	})
	g.Go(func() error {
		urlMap = SignPrivateKeys(gctx, client, traceID, requesterID, membershipID, scopePrefix, fileKeys)
		return nil
	})
	_ = g.Wait()

	if usersMap == nil {
		usersMap = map[ID]UserProfile{}
	}
	if urlMap == nil {
		urlMap = map[string]string{}
	}
	return usersMap, urlMap
}

func HydrateMessages(
	ctx context.Context,
	client *PeacockClient,
	traceID string,
	requesterID ID,
	membershipID ID,
	scopePrefix string,
	raw []UpstreamMessage,
) []HydratedMessage {
	if len(raw) == 0 {
		return make([]HydratedMessage, 0)
	}

	type parsedMsg struct {
		text, contentType   string
		att                 *Attachment
		rText, rContentType string
		rAtt                *Attachment
	}

	parsed := make([]parsedMsg, len(raw))
	userIDs := make([]ID, 0, len(raw)*2)
	fileKeys := make([]string, 0)

	for i, m := range raw {
		text, cType, att := parseContent(m.Content, m.Status)
		p := parsedMsg{text: text, contentType: cType, att: att}
		userIDs = append(userIDs, m.SenderID)
		if att != nil {
			fileKeys = append(fileKeys, att.FileKey)
		}
		if m.ReplyToID != "" {
			rText, rType, rAtt := parseContent(m.ReplyContent, "")
			p.rText, p.rContentType, p.rAtt = rText, rType, rAtt
			userIDs = append(userIDs, m.ReplierID)
			if rAtt != nil {
				fileKeys = append(fileKeys, rAtt.FileKey)
			}
		}
		parsed[i] = p
	}

	usersMap, urlMap := hydrateUsersAndKeys(ctx, client, traceID, requesterID, membershipID, scopePrefix, userIDs, fileKeys)

	out := make([]HydratedMessage, len(raw))
	for i, m := range raw {
		p := parsed[i]
		if p.att != nil {
			p.att.DownloadURL = urlMap[p.att.FileKey]
		}
		var reply *MessageReply
		if m.ReplyToID != "" {
			if p.rAtt != nil {
				p.rAtt.DownloadURL = urlMap[p.rAtt.FileKey]
			}
			reply = &MessageReply{
				MessageID:   m.ReplyToID,
				Content:     m.ReplyContent,
				Text:        p.rText,
				ContentType: p.rContentType,
				Attachment:  p.rAtt,
				Sender:      toUserSummary(usersMap, m.ReplierID),
			}
		}
		out[i] = HydratedMessage{
			MessageID:   m.MessageID,
			Status:      m.Status,
			CreatedAt:   m.CreateAt,
			Content:     m.Content,
			Text:        p.text,
			ContentType: p.contentType,
			Attachment:  p.att,
			Sender:      toUserSummary(usersMap, m.SenderID),
			Reply:       reply,
		}
	}
	return out
}

func HydrateComments(
	ctx context.Context,
	client *PeacockClient,
	traceID string,
	requesterID ID,
	membershipID ID,
	postID ID,
	raw []UpstreamComment,
	extraUserIDs ...ID,
) ([]HydratedComment, map[ID]UserProfile) {
	scopePrefix := "posts/" + string(postID) + "/"
	if len(raw) == 0 {
		usersMap := FetchUsersMap(ctx, client, traceID, requesterID, extraUserIDs)
		return make([]HydratedComment, 0), usersMap
	}

	type parsedCmt struct {
		text, contentType   string
		att                 *Attachment
		rText, rContentType string
		rAtt                *Attachment
	}

	parsed := make([]parsedCmt, len(raw))
	userIDs := make([]ID, 0, len(raw)*2+len(extraUserIDs))
	userIDs = append(userIDs, extraUserIDs...)
	fileKeys := make([]string, 0)

	for i, cm := range raw {
		text, cType, att := parseContent(cm.Content, cm.Status)
		p := parsedCmt{text: text, contentType: cType, att: att}
		userIDs = append(userIDs, cm.SenderID)
		if att != nil {
			fileKeys = append(fileKeys, att.FileKey)
		}
		if cm.ReplyToID != "" {
			rText, rType, rAtt := parseContent(cm.ReplyContent, "")
			p.rText, p.rContentType, p.rAtt = rText, rType, rAtt
			userIDs = append(userIDs, cm.ReplierID)
			if rAtt != nil {
				fileKeys = append(fileKeys, rAtt.FileKey)
			}
		}
		parsed[i] = p
	}

	usersMap, urlMap := hydrateUsersAndKeys(ctx, client, traceID, requesterID, membershipID, scopePrefix, userIDs, fileKeys)

	out := make([]HydratedComment, len(raw))
	for i, cm := range raw {
		p := parsed[i]
		if p.att != nil {
			p.att.DownloadURL = urlMap[p.att.FileKey]
		}
		var reply *CommentReply
		if cm.ReplyToID != "" {
			if p.rAtt != nil {
				p.rAtt.DownloadURL = urlMap[p.rAtt.FileKey]
			}
			reply = &CommentReply{
				CommentID:   cm.ReplyToID,
				Content:     cm.ReplyContent,
				Text:        p.rText,
				ContentType: p.rContentType,
				Attachment:  p.rAtt,
				Sender:      toUserSummary(usersMap, cm.ReplierID),
			}
		}
		out[i] = HydratedComment{
			CommentID:   cm.CommentID,
			Status:      cm.Status,
			CreatedAt:   cm.CreatedAt,
			Content:     cm.Content,
			Text:        p.text,
			ContentType: p.contentType,
			Attachment:  p.att,
			Sender:      toUserSummary(usersMap, cm.SenderID),
			Reply:       reply,
		}
	}
	return out, usersMap
}
