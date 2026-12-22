package agent

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
)

// MoveInspect reads a database of the node before it moves.
func (c *Client) MoveInspect(ctx context.Context, database string, port int) (*MoveSource, error) {
	var out MoveSource
	return &out, c.do(ctx, http.MethodGet, "/v1/move/source?port="+strconv.Itoa(port)+"&database="+url.QueryEscape(database), nil, &out)
}

// MoveSource runs one action on the source of a move.
func (c *Client) MoveSource(ctx context.Context, r MoveSourceRequest) error {
	return c.do(ctx, http.MethodPost, "/v1/move/source", r, nil)
}

// MoveRoles compares or creates roles on the target of a move.
func (c *Client) MoveRoles(ctx context.Context, r MoveRolesRequest) (*MoveRoles, error) {
	var out MoveRoles
	return &out, c.do(ctx, http.MethodPost, "/v1/move/roles", r, &out)
}

// MoveSettings applies the settings of the source database to the copy.
func (c *Client) MoveSettings(ctx context.Context, r MoveSettingsRequest) error {
	return c.do(ctx, http.MethodPost, "/v1/move/settings", r, nil)
}

// EntryPause pauses, reloads or resumes a database in the shared address.
func (c *Client) EntryPause(ctx context.Context, r EntryPauseRequest) error {
	return c.do(ctx, http.MethodPost, "/v1/entry/database", r, nil)
}
