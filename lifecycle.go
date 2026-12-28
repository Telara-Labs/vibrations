package coordination

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

type CloseInput struct {
	Decisions  []string
	Handoffs   []string
	Unanswered []string
}

func (s *Service) CloseChannel(ctx context.Context, who Identity, id string, in CloseInput) error {
	c, _, r, err := s.member(ctx, who, id)
	if err != nil {
		return err
	}
	if c.Closed() {
		return ErrClosed
	}
	if c.Kind == KindAnnouncement && !s.mayAnnounce(ctx, who, r) {
		return ErrNotAllowed
	}
	texts := append(append(append([]string{}, in.Decisions...), in.Handoffs...), in.Unanswered...)
	for _, text := range texts {
		if len(text) > MaxBodyBytes {
			return fmt.Errorf("%w: a summary entry is longer than %d bytes", ErrBadInput, MaxBodyBytes)
		}
	}
	if len(texts) > MaxChannelMsgs {
		return fmt.Errorf("%w: a summary holds at most %d entries", ErrBadInput, MaxChannelMsgs)
	}
	if err := s.screen(ctx, who, c.Kind, c.Reach, isPrivate(c), texts...); err != nil {
		return err
	}
	if s.opts.Feed != nil {
		if err := s.promote(ctx, who, c, in); err != nil {
			return fmt.Errorf("promote summary: %w", err)
		}
	}
	return s.finish(ctx, who, c, "close_channel")
}

func (s *Service) promote(ctx context.Context, who Identity, c ChannelRecord, in CloseInput) error {
	claims, err := s.store.MemberClaims(ctx, c.Workspace, c.ID)
	if err != nil {
		return err
	}
	members, err := s.store.Members(ctx, c.Workspace, c.ID)
	if err != nil {
		return err
	}
	participants := make([]Identity, len(members))
	for i, m := range members {
		participants[i] = m.Identity
	}
	return s.opts.Feed.Promote(ctx, Summary{Channel: c.ID, Kind: c.Kind, Resource: c.Resource, Reach: c.Reach, Workspace: c.Workspace,
		Decisions: in.Decisions, Handoffs: in.Handoffs, Unanswered: in.Unanswered, Claims: claims, ClosedBy: who, Participants: participants})
}

func (s *Service) finish(ctx context.Context, who Identity, c ChannelRecord, action string) error {
	now := s.now()
	e := s.event(who, action, c.ID)
	if err := s.store.CloseChannel(ctx, c.Workspace, c.ID, now, e); err != nil {
		return err
	}
	if err := s.audited(ctx, e); err != nil {
		return err
	}
	c.ClosedAt = now
	if err := s.arm(ctx, c, c.Active); err != nil {
		return err
	}
	if s.opts.HotAfterClose <= 0 {
		if err := s.seal(ctx, c); err != nil {
			return fmt.Errorf("seal channel %s: %w", c.ID, err)
		}
		c.Sealed = true
	}
	return s.arm(ctx, c, c.Active)
}

func (s *Service) deadline(c ChannelRecord) time.Time {
	switch {
	case !c.Closed():
		if s.opts.IdleClose > 0 {
			return c.Active.Add(s.opts.IdleClose)
		}
	case !c.Sealed && !s.dropsUnsealed():
		return c.ClosedAt.Add(s.opts.HotAfterClose)
	case s.opts.KeepClosed > 0:
		return c.ClosedAt.Add(s.opts.KeepClosed)
	}
	return time.Time{}
}

func (s *Service) dropsUnsealed() bool {
	return s.opts.KeepClosed > 0 && s.opts.KeepClosed <= s.opts.HotAfterClose
}

func (s *Service) arm(ctx context.Context, c ChannelRecord, active time.Time) error {
	c.Active = active
	at := s.deadline(c)
	if s.opts.OnDeadline == nil || at.IsZero() {
		return nil
	}
	if err := s.opts.OnDeadline(ctx, c.Workspace, c.ID, at); err != nil {
		return fmt.Errorf("schedule channel deadline: %w", err)
	}
	return nil
}

func (s *Service) Sweep(ctx context.Context, workspace, id string) (time.Time, error) {
	actor := Identity{Workspace: workspace, User: "system", Session: "lifecycle"}
	for {
		c, err := s.store.Channel(ctx, workspace, id)
		if errors.Is(err, ErrNotFound) {
			return time.Time{}, nil
		}
		if err != nil {
			return time.Time{}, err
		}
		at := s.deadline(c)
		if at.IsZero() || at.After(s.now()) {
			return at, nil
		}
		switch {
		case !c.Closed():
			err = s.finish(ctx, actor, c, "expire_channel")
			if errors.Is(err, ErrClosed) {
				err = nil
			}
		case !c.Sealed && !s.dropsUnsealed():
			err = s.seal(ctx, c)
		default:
			e := s.event(actor, "erase_channel", id)
			if err = s.store.Erase(ctx, workspace, id, e); err == nil {
				err = s.audited(ctx, e)
			}
		}
		if err != nil {
			return time.Time{}, err
		}
	}
}

type segmentEntry struct {
	ID      int64       `json:"id"`
	Session string      `json:"s"`
	User    string      `json:"u"`
	Team    *string     `json:"g,omitempty"`
	Attrs   string      `json:"a,omitempty"`
	Kind    MessageKind `json:"k"`
	Body    string      `json:"b"`
	At      int64       `json:"t"`
}

func (s *Service) seal(ctx context.Context, c ChannelRecord) error {
	c.Sealed = false
	records, err := s.messages(ctx, c, 0, MaxChannelMsgs+1)
	if err != nil {
		return err
	}
	if len(records) > MaxChannelMsgs {
		return fmt.Errorf("channel %s holds more than %d messages", c.ID, MaxChannelMsgs)
	}
	entries := make([]segmentEntry, len(records))
	for i, m := range records {
		entries[i] = segmentEntry{ID: m.ID, Session: m.Author.Session, User: m.Author.User, Team: &m.Author.Team, Attrs: m.Author.Attrs,
			Kind: m.Kind, Body: string(m.Body), At: m.At.UnixMilli()}
	}
	encoded, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	var packed bytes.Buffer
	zw := gzip.NewWriter(&packed)
	if _, err := zw.Write(encoded); err != nil {
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	sealed, err := s.opts.Sealer.Seal(c.ID, packed.Bytes())
	if err != nil {
		return err
	}
	return s.store.Seal(ctx, c.Workspace, c.ID, Segment{Body: sealed, Count: len(entries)})
}

func (s *Service) openSegment(ctx context.Context, c ChannelRecord) ([]MessageRecord, error) {
	g, err := s.store.Segment(ctx, c.Workspace, c.ID)
	if err != nil {
		return nil, err
	}
	packed, err := s.opts.Sealer.Open(c.ID, g.Body)
	if err != nil {
		return nil, err
	}
	zr, err := gzip.NewReader(bytes.NewReader(packed))
	if err != nil {
		return nil, err
	}
	encoded, err := io.ReadAll(zr)
	if err != nil {
		return nil, err
	}
	var entries []segmentEntry
	if err := json.Unmarshal(encoded, &entries); err != nil {
		return nil, err
	}
	out := make([]MessageRecord, 0, len(entries))
	for _, e := range entries {
		team := c.Owner.Team
		if e.Team != nil {
			team = *e.Team
		}
		out = append(out, MessageRecord{ID: e.ID, Workspace: c.Workspace, Channel: c.ID, Kind: e.Kind, Body: []byte(e.Body), At: time.UnixMilli(e.At),
			Author: Identity{Workspace: c.Workspace, User: e.User, Team: team, Session: e.Session, Attrs: e.Attrs}})
	}
	return out, nil
}

func (s *Service) Erase(ctx context.Context, who Identity, id string) error {
	c, _, _, err := s.member(ctx, who, id)
	if err != nil {
		return err
	}
	if !c.Closed() {
		return fmt.Errorf("%w: only a closed channel can be erased", ErrBadInput)
	}
	e := s.event(who, "erase_channel", id)
	if err := s.store.Erase(ctx, c.Workspace, id, e); err != nil {
		return err
	}
	return s.audited(ctx, e)
}

func (s *Service) AuditCount(ctx context.Context, workspace string) (int, error) {
	if s.db == nil {
		return 0, fmt.Errorf("%w: the audit table is held by the host", ErrBadInput)
	}
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM audit WHERE workspace=?`, workspace).Scan(&n)
	return n, err
}
