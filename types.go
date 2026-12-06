package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path"
	"strconv"
	"strings"
)

// ID represents a 64-bit Snowflake identifier.
// It unmarshals from either a JSON number or JSON string (preserving full int64 precision)
// and always marshals back to JSON as a string for JavaScript safety.
type ID string

func (id *ID) UnmarshalJSON(data []byte) error {
	b := bytes.TrimSpace(data)
	if len(b) == 0 || bytes.Equal(b, []byte("null")) {
		*id = ""
		return nil
	}
	if b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*id = ID(strings.TrimSpace(s))
		return nil
	}
	if _, err := strconv.ParseInt(string(b), 10, 64); err != nil {
		return fmt.Errorf("invalid numeric ID %q: %w", string(b), err)
	}
	*id = ID(string(b))
	return nil
}

func (id ID) MarshalJSON() ([]byte, error) {
	return json.Marshal(string(id))
}

func (id ID) ValidNumeric() bool {
	if id == "" {
		return false
	}
	v, err := strconv.ParseInt(string(id), 10, 64)
	return err == nil && v > 0
}

// ---------- Upstream DTOs (PeacockXTR JSON contracts) ----------

type UpstreamUser struct {
	UserID    ID     `json:"userId"`
	UserName  string `json:"userName"`
	FirstName string `json:"firstName"`
	LastName  string `json:"lastName"`
	FullName  string `json:"fullName"`
	Email     string `json:"email,omitempty"`
	Status    string `json:"status"`
	AvatarURL string `json:"avatarUrl"`
	Bio       string `json:"bio"`
	CreateAt  string `json:"createAt"`
	Online    bool   `json:"online"`
}

type UpstreamTeam struct {
	TeamID      ID     `json:"teamId"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Status      string `json:"status"`
	Type        string `json:"type"`
}

type UpstreamMembership struct {
	MembershipID ID     `json:"membershipId"`
	UserID       ID     `json:"userId"`
	TeamID       ID     `json:"teamId"`
	Role         string `json:"role"`
}

type UpstreamChannel struct {
	ChannelID   ID     `json:"channelId"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Status      string `json:"status"`
	CreateBy    ID     `json:"createBy"`
}

type UpstreamMessage struct {
	MessageID    ID     `json:"messageId"`
	SenderID     ID     `json:"senderId"`
	Content      string `json:"content"`
	CreateAt     string `json:"createAt"`
	Status       string `json:"status"`
	ReplyToID    ID     `json:"replyToId"`
	ReplyContent string `json:"replyContent"`
	ReplierID    ID     `json:"replierId"`
}

type UpstreamPost struct {
	PostID      ID     `json:"postId"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Status      string `json:"status"`
	CreateAt    string `json:"createAt"`
	UpdateAt    string `json:"updateAt"`
	CreateBy    ID     `json:"createBy"`
}

type UpstreamComment struct {
	CommentID    ID     `json:"commentId"`
	SenderID     ID     `json:"senderId"`
	Content      string `json:"content"`
	CreatedAt    string `json:"createdAt"`
	Status       string `json:"status"`
	ReplyToID    ID     `json:"replyToId"`
	ReplyContent string `json:"replyContent"`
	ReplierID    ID     `json:"replierId"`
}

type UpstreamEvent struct {
	EventID   ID     `json:"eventId"`
	Title     string `json:"title"`
	Content   string `json:"content"`
	Status    string `json:"status"`
	StartTime string `json:"startTime"`
	EndTime   string `json:"endTime"`
	CreateAt  string `json:"createAt"`
	CreateBy  ID     `json:"createBy"`
}

type UpstreamEmoji struct {
	EmojiName  string `json:"emojiName"`
	ObjectName string `json:"objectName"`
}

type UpstreamPrivateSession struct {
	PrivateSessionID ID `json:"privateSessionId"`
	PartnerID        ID `json:"partnerId"`
}

type UpstreamErrorBody struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

// ---------- BFF Aggregated Response DTOs ----------

type ErrorEnvelope struct {
	Error   string `json:"error"`
	Message string `json:"message"`
	TraceID string `json:"traceId"`
}

type Page[T any] struct {
	Items      []T  `json:"items"`
	NextCursor *ID  `json:"nextCursor"`
	HasMore    bool `json:"hasMore"`
}

type UserSummary struct {
	UserID    ID     `json:"userId"`
	UserName  string `json:"userName"`
	FullName  string `json:"fullName"`
	AvatarURL string `json:"avatarUrl"`
	Online    bool   `json:"online"`
}

type UserProfile struct {
	UserID    ID     `json:"userId"`
	UserName  string `json:"userName"`
	FirstName string `json:"firstName"`
	LastName  string `json:"lastName"`
	FullName  string `json:"fullName"`
	Email     string `json:"email,omitempty"`
	Status    string `json:"status"`
	AvatarURL string `json:"avatarUrl"`
	Bio       string `json:"bio"`
	CreatedAt string `json:"createdAt"`
	Online    bool   `json:"online"`
}

type TeamSummary struct {
	TeamID       ID     `json:"teamId"`
	Name         string `json:"name"`
	Description  string `json:"description"`
	Status       string `json:"status"`
	Type         string `json:"type"`
	MembershipID ID     `json:"membershipId"`
	Role         string `json:"role"`
}

type MyMembershipSummary struct {
	MembershipID ID     `json:"membershipId"`
	Role         string `json:"role"`
}

type MemberItem struct {
	MembershipID ID          `json:"membershipId"`
	Role         string      `json:"role"`
	User         UserSummary `json:"user"`
}

type EmojiItem struct {
	EmojiName  string `json:"emojiName"`
	ObjectName string `json:"objectName"`
	ImageURL   string `json:"imageUrl"`
}

type SessionItem struct {
	PrivateSessionID ID          `json:"privateSessionId"`
	Partner          UserSummary `json:"partner"`
}

type Attachment struct {
	Type        string `json:"type"`
	FileKey     string `json:"fileKey"`
	FileName    string `json:"fileName"`
	MimeType    string `json:"mimeType"`
	FileSize    int64  `json:"fileSize"`
	DownloadURL string `json:"downloadUrl"`
}

type MessageReply struct {
	MessageID   ID          `json:"messageId"`
	Content     string      `json:"content"`
	Text        string      `json:"text"`
	ContentType string      `json:"contentType"`
	Attachment  *Attachment `json:"attachment,omitempty"`
	Sender      UserSummary `json:"sender"`
}

type HydratedMessage struct {
	MessageID   ID            `json:"messageId"`
	Status      string        `json:"status"`
	CreatedAt   string        `json:"createdAt"`
	Content     string        `json:"content"`
	Text        string        `json:"text"`
	ContentType string        `json:"contentType"`
	Attachment  *Attachment   `json:"attachment,omitempty"`
	Sender      UserSummary   `json:"sender"`
	Reply       *MessageReply `json:"reply,omitempty"`
}

type CommentReply struct {
	CommentID   ID          `json:"commentId"`
	Content     string      `json:"content"`
	Text        string      `json:"text"`
	ContentType string      `json:"contentType"`
	Attachment  *Attachment `json:"attachment,omitempty"`
	Sender      UserSummary `json:"sender"`
}

type HydratedComment struct {
	CommentID   ID            `json:"commentId"`
	Status      string        `json:"status"`
	CreatedAt   string        `json:"createdAt"`
	Content     string        `json:"content"`
	Text        string        `json:"text"`
	ContentType string        `json:"contentType"`
	Attachment  *Attachment   `json:"attachment,omitempty"`
	Sender      UserSummary   `json:"sender"`
	Reply       *CommentReply `json:"reply,omitempty"`
}

type HydratedPost struct {
	PostID      ID          `json:"postId"`
	Title       string      `json:"title"`
	Description string      `json:"description"`
	Status      string      `json:"status"`
	CreatedAt   string      `json:"createdAt"`
	UpdatedAt   string      `json:"updatedAt"`
	Author      UserSummary `json:"author"`
}

type HydratedEvent struct {
	EventID   ID          `json:"eventId"`
	Title     string      `json:"title"`
	Content   string      `json:"content"`
	Status    string      `json:"status"`
	StartTime string      `json:"startTime"`
	EndTime   string      `json:"endTime"`
	CreatedAt string      `json:"createdAt"`
	Creator   UserSummary `json:"creator"`
}

type BootstrapResponse struct {
	Me              UserProfile   `json:"me"`
	Teams           []TeamSummary `json:"teams"`
	PrivateSessions []SessionItem `json:"privateSessions"`
}

type TeamOverviewResponse struct {
	Team         UpstreamTeam          `json:"team"`
	MyMembership MyMembershipSummary   `json:"myMembership"`
	Channels     Page[UpstreamChannel] `json:"channels"`
	Emojis       []EmojiItem           `json:"emojis"`
	Members      []MemberItem          `json:"members"`
	MemberCount  int                   `json:"memberCount"`
}

type PostDetailResponse struct {
	Post     HydratedPost          `json:"post"`
	Comments Page[HydratedComment] `json:"comments"`
}

// ---------- Helpers ----------

type parsedContent struct {
	Type           string `json:"type"`
	ContentPayload string `json:"contentPayload"`
	FileKey        string `json:"fileKey"`
	FileName       string `json:"fileName"`
	MimeType       string `json:"mimeType"`
	FileSize       int64  `json:"fileSize"`
}

func resolvePublicURL(baseURL, raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "http://") ||
		strings.HasPrefix(trimmed, "https://") ||
		strings.HasPrefix(trimmed, "/peacock-bucket-public/") {
		return trimmed
	}

	clean := strings.TrimLeft(trimmed, "/")
	if clean == "" {
		return ""
	}
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if strings.HasPrefix(clean, "peacock-bucket-public/") {
		return base + "/" + clean
	}
	if !strings.Contains(path.Base(clean), ".") {
		clean += ".webp"
	}
	return base + "/peacock-bucket-public/" + clean
}

func parseContent(raw, status string) (text, contentType string, att *Attachment) {
	if strings.EqualFold(strings.TrimSpace(status), "DELETED") {
		return raw, "text", nil
	}
	trimmed := strings.TrimSpace(raw)
	if !strings.HasPrefix(trimmed, "{") {
		return raw, "text", nil
	}
	var pc parsedContent
	if err := json.Unmarshal([]byte(trimmed), &pc); err != nil || strings.TrimSpace(pc.Type) == "" {
		return raw, "text", nil
	}
	if strings.TrimSpace(pc.FileKey) != "" {
		return pc.ContentPayload, pc.Type, &Attachment{
			Type:     pc.Type,
			FileKey:  strings.TrimSpace(pc.FileKey),
			FileName: pc.FileName,
			MimeType: pc.MimeType,
			FileSize: pc.FileSize,
		}
	}
	return pc.ContentPayload, pc.Type, nil
}

func toUserProfile(u UpstreamUser, publicBaseURL string) UserProfile {
	return UserProfile{
		UserID:    u.UserID,
		UserName:  u.UserName,
		FirstName: u.FirstName,
		LastName:  u.LastName,
		FullName:  u.FullName,
		Email:     u.Email,
		Status:    u.Status,
		AvatarURL: resolvePublicURL(publicBaseURL, u.AvatarURL),
		Bio:       u.Bio,
		CreatedAt: u.CreateAt,
		Online:    u.Online,
	}
}

func toUserSummary(users map[ID]UserProfile, fallbackID ID) UserSummary {
	if u, ok := users[fallbackID]; ok {
		full := u.FullName
		if full == "" {
			full = strings.TrimSpace(u.FirstName + " " + u.LastName)
		}
		return UserSummary{
			UserID:    u.UserID,
			UserName:  u.UserName,
			FullName:  full,
			AvatarURL: u.AvatarURL,
			Online:    u.Online,
		}
	}
	return UserSummary{
		UserID:   fallbackID,
		UserName: "Unknown",
		FullName: "Unknown User",
	}
}

func buildPage[T any](items []T, pageSize int, idFn func(T) ID) Page[T] {
	if items == nil {
		items = make([]T, 0)
	}
	var next *ID
	if len(items) > 0 {
		last := idFn(items[len(items)-1])
		next = &last
	}
	return Page[T]{
		Items:      items,
		NextCursor: next,
		HasMore:    pageSize > 0 && len(items) >= pageSize,
	}
}
