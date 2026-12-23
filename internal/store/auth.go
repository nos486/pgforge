package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/argon2"
)

// Panel users, sessions and API tokens (plan §14: RBAC, LDAP/AD, TOTP).

// User is a panel user. Source is "local" or "ldap".
type User struct {
	Name        string `json:"name"`
	Role        string `json:"role"`
	Source      string `json:"source"`
	TOTPEnabled bool   `json:"totp_enabled"`
	Disabled    bool   `json:"disabled"`
	CreatedAt   string `json:"created_at"`
	LastLogin   string `json:"last_login"`
	LockedUntil string `json:"locked_until,omitempty"`
	// Clusters are the roles on single clusters, next to Role, which holds
	// on every cluster ("none": on no other cluster).
	Clusters map[string]string `json:"clusters"`
	// LDAPClusters are the cluster roles that come from directory groups.
	LDAPClusters map[string]string `json:"ldap_clusters,omitempty"`
}

// ErrBadLogin hides whether the user or the password was wrong.
var ErrBadLogin = errors.New("wrong user name, password or code")

// ErrLocked is returned while an account is locked after failed logins.
var ErrLocked = errors.New("too many failed logins; try again later")

const (
	argonTime    = 2
	argonMemory  = 64 * 1024
	argonThreads = 2
	// LockAfter failed logins lock an account for LockFor.
	LockAfter = 5
	LockFor   = 5 * time.Minute
)

// HashPassword returns an argon2id hash in the usual encoded form.
func HashPassword(pw string) (string, error) {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	k := argon2.IDKey([]byte(pw), salt, argonTime, argonMemory, argonThreads, 32)
	b64 := base64.RawStdEncoding.EncodeToString
	return fmt.Sprintf("$argon2id$v=19$m=%d,t=%d,p=%d$%s$%s", argonMemory, argonTime, argonThreads, b64(salt), b64(k)), nil
}

// CheckPassword verifies pw against an argon2id hash.
func CheckPassword(hash, pw string) bool {
	f := strings.Split(hash, "$")
	if len(f) != 6 || f[1] != "argon2id" {
		return false
	}
	var m, t uint32
	var p uint8
	if _, err := fmt.Sscanf(f[3], "m=%d,t=%d,p=%d", &m, &t, &p); err != nil {
		return false
	}
	salt, err1 := base64.RawStdEncoding.DecodeString(f[4])
	want, err2 := base64.RawStdEncoding.DecodeString(f[5])
	if err1 != nil || err2 != nil {
		return false
	}
	got := argon2.IDKey([]byte(pw), salt, t, m, p, uint32(len(want)))
	return subtle.ConstantTimeCompare(got, want) == 1
}

const userCols = `name,role,source,totp_enabled,disabled,created_at,last_login,locked_until`

func scanUser(sc interface{ Scan(...any) error }) (*User, error) {
	var u User
	var totp, dis int
	if err := sc.Scan(&u.Name, &u.Role, &u.Source, &totp, &dis, &u.CreatedAt, &u.LastLogin, &u.LockedUntil); err != nil {
		return nil, err
	}
	u.TOTPEnabled, u.Disabled = totp == 1, dis == 1
	return &u, nil
}

// Users lists the panel users.
func (s *Store) Users(ctx context.Context) ([]User, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+userCols+` FROM users ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []User{}
	for rows.Next() {
		u, err := scanUser(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *u)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close() // one connection: free it before the next query
	return out, s.addAccess(ctx, "", out)
}

// GetUser returns one user.
func (s *Store) GetUser(ctx context.Context, name string) (*User, error) {
	u, err := scanUser(s.db.QueryRowContext(ctx, `SELECT `+userCols+` FROM users WHERE name=?`, name))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	l := []User{*u}
	if err := s.addAccess(ctx, name, l); err != nil {
		return nil, err
	}
	return &l[0], nil
}

// PutUser creates or changes a user. An empty password keeps the current
// one; a new local user needs a password. Clusters replaces the roles on
// single clusters; nil keeps them. A new password ends the sessions of the user.
func (s *Store) PutUser(ctx context.Context, u User, password, actor string) error {
	return s.putUser(ctx, u, password, actor, "")
}

func (s *Store) putUser(ctx context.Context, u User, password, actor, keep string) error {
	hash := ""
	if password != "" {
		var err error
		if hash, err = HashPassword(password); err != nil {
			return err
		}
	}
	var have map[string]string
	if u.Clusters != nil {
		acc, err := s.clusterAccess(ctx, u.Name)
		if err != nil {
			return err
		}
		have = acc[u.Name][AccessManual]
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var exists int
	_ = tx.QueryRowContext(ctx, `SELECT count(*) FROM users WHERE name=?`, u.Name).Scan(&exists)
	if u.Source == "" {
		u.Source = "local"
	}
	dis := 0
	if u.Disabled {
		dis = 1
	}
	if exists == 0 {
		if hash == "" && u.Source == "local" {
			return errors.New("a new local user needs a password")
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO users(name,role,source,password_hash,disabled,created_at) VALUES(?,?,?,?,?,?)`, u.Name, u.Role, u.Source, hash, dis, now())
	} else if hash != "" {
		_, err = tx.ExecContext(ctx, `UPDATE users SET role=?, disabled=?, password_hash=?, failed=0, locked_until='' WHERE name=?`, u.Role, dis, hash, u.Name)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE users SET role=?, disabled=? WHERE name=?`, u.Role, dis, u.Name)
	}
	if err != nil {
		return err
	}
	if u.Disabled {
		if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE user=?`, u.Name); err != nil {
			return err
		}
	} else if exists > 0 && hash != "" {
		// Whoever had the old password is signed out. API tokens are scripts'; they
		// are in the list of the user.
		if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE user=? AND kind='session' AND hash<>?`, u.Name, tokenHash(keep)); err != nil {
			return err
		}
	}
	detail := fmt.Sprintf("role=%s disabled=%v password_changed=%v", u.Role, u.Disabled, hash != "")
	if err := appendAudit(ctx, tx, actor, "user.put", u.Name, detail); err != nil {
		return err
	}
	if u.Clusters != nil {
		if err := setAccess(ctx, tx, u.Name, AccessManual, have, u.Clusters, actor); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// DeleteUser removes a user and its sessions and tokens.
func (s *Store) DeleteUser(ctx context.Context, name, actor string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `DELETE FROM users WHERE name=?`, name)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE user=?`, name); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM cluster_access WHERE user=?`, name); err != nil {
		return err
	}
	if err := appendAudit(ctx, tx, actor, "user.delete", name, ""); err != nil {
		return err
	}
	return tx.Commit()
}

// ChangePassword sets the user's own new password and signs out every session
// but the one of the bearer value session.
func (s *Store) ChangePassword(ctx context.Context, name, password, session string) error {
	u, err := s.GetUser(ctx, name)
	if err != nil {
		return err
	}
	u.Clusters = nil // keep them
	return s.putUser(ctx, *u, password, name, session)
}

// CheckLogin verifies a local password and counts failures (lockout after
// LockAfter). It returns the user on success.
func (s *Store) CheckLogin(ctx context.Context, name, password string) (*User, error) {
	var hash, locked string
	var dis, failed int
	err := s.db.QueryRowContext(ctx, `SELECT password_hash,disabled,failed,locked_until FROM users WHERE name=? AND source='local'`, name).Scan(&hash, &dis, &failed, &locked)
	if errors.Is(err, sql.ErrNoRows) {
		CheckPassword("$argon2id$v=19$m=65536,t=2,p=2$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", password) // same cost as a real check
		return nil, ErrBadLogin
	}
	if err != nil {
		return nil, err
	}
	if locked != "" {
		if t, err := time.Parse(time.RFC3339Nano, locked); err == nil && time.Now().Before(t) {
			return nil, ErrLocked
		}
	}
	if dis == 1 || !CheckPassword(hash, password) {
		s.LoginFailed(ctx, name)
		return nil, ErrBadLogin
	}
	return s.GetUser(ctx, name)
}

// LoginFailed counts a failed login and locks the account after LockAfter.
func (s *Store) LoginFailed(ctx context.Context, name string) {
	_, _ = s.db.ExecContext(ctx, `UPDATE users SET failed=failed+1,
		locked_until=CASE WHEN failed+1 >= ? THEN ? ELSE locked_until END WHERE name=?`,
		LockAfter, time.Now().Add(LockFor).UTC().Format(time.RFC3339Nano), name)
	_ = s.Audit(ctx, name, "login.failed", name, "")
}

// LoginOK resets the failure count.
func (s *Store) LoginOK(ctx context.Context, name string) {
	_, _ = s.db.ExecContext(ctx, `UPDATE users SET failed=0, locked_until='', last_login=? WHERE name=?`, now(), name)
}

// --- TOTP secrets (encrypted with the master key) ---

// SetTOTP stores a TOTP secret; enabled=false keeps it pending until the
// user confirms a code. An empty secret removes TOTP.
func (s *Store) SetTOTP(ctx context.Context, name string, secret []byte, enabled bool, actor string) error {
	var nonce, ct []byte
	if len(secret) > 0 {
		nonce = make([]byte, s.aes.NonceSize())
		if _, err := rand.Read(nonce); err != nil {
			return err
		}
		ct = s.aes.Seal(nil, nonce, secret, []byte("totp/"+name))
	}
	en := 0
	if enabled {
		en = 1
	}
	res, err := s.db.ExecContext(ctx, `UPDATE users SET totp_nonce=?, totp_secret=?, totp_enabled=? WHERE name=?`, nonce, ct, en, name)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	action := "user.totp.pending"
	switch {
	case len(secret) == 0:
		action = "user.totp.reset"
	case enabled:
		action = "user.totp.enabled"
	}
	return s.Audit(ctx, actor, action, name, "")
}

// EnableTOTP turns a pending secret on.
func (s *Store) EnableTOTP(ctx context.Context, name string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE users SET totp_enabled=1 WHERE name=? AND totp_secret IS NOT NULL`, name)
	if err == nil {
		err = s.Audit(ctx, name, "user.totp.enabled", name, "")
	}
	return err
}

// TOTP returns the user's secret (pending or enabled) and whether it is on.
func (s *Store) TOTP(ctx context.Context, name string) ([]byte, bool, error) {
	var nonce, ct []byte
	var en int
	err := s.db.QueryRowContext(ctx, `SELECT totp_nonce,totp_secret,totp_enabled FROM users WHERE name=?`, name).Scan(&nonce, &ct, &en)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, ErrNotFound
	}
	if err != nil || len(ct) == 0 {
		return nil, false, err
	}
	sec, err := s.aes.Open(nil, nonce, ct, []byte("totp/"+name))
	return sec, en == 1, err
}

// --- sessions and API tokens ---

// Session is a login session or an API token.
type Session struct {
	ID        string `json:"id"` // first 12 hex characters of the hash
	User      string `json:"user"`
	Kind      string `json:"kind"` // session | token
	Name      string `json:"name,omitempty"`
	CreatedAt string `json:"created_at"`
	ExpiresAt string `json:"expires_at"`
	LastSeen  string `json:"last_seen"`
}

func tokenHash(tok string) string {
	h := sha256.Sum256([]byte(tok))
	return hex.EncodeToString(h[:])
}

// NewSession stores a session or API token for the user and returns the
// bearer value (only its hash is kept).
func (s *Store) NewSession(ctx context.Context, user, kind, name string, ttl time.Duration) (string, time.Time, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", time.Time{}, err
	}
	prefix := "pgfs_"
	if kind == "token" {
		prefix = "pgft_"
	}
	tok := prefix + base64.RawURLEncoding.EncodeToString(b)
	exp := time.Now().Add(ttl).UTC()
	ts := now()
	_, err := s.db.ExecContext(ctx, `INSERT INTO sessions(hash,user,kind,name,created_at,expires_at,last_seen) VALUES(?,?,?,?,?,?,?)`,
		tokenHash(tok), user, kind, name, ts, exp.Format(time.RFC3339Nano), ts)
	return tok, exp, err
}

// LookupSession returns the session of a bearer value. Login sessions
// also expire after idle without use; tokens only at their expiry.
func (s *Store) LookupSession(ctx context.Context, tok string, idle time.Duration) (*Session, error) {
	h := tokenHash(tok)
	var se Session
	err := s.db.QueryRowContext(ctx, `SELECT user,kind,name,created_at,expires_at,last_seen FROM sessions WHERE hash=?`, h).
		Scan(&se.User, &se.Kind, &se.Name, &se.CreatedAt, &se.ExpiresAt, &se.LastSeen)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	se.ID = h[:12]
	nowT := time.Now()
	exp, _ := time.Parse(time.RFC3339Nano, se.ExpiresAt)
	seen, _ := time.Parse(time.RFC3339Nano, se.LastSeen)
	if nowT.After(exp) || (se.Kind == "session" && idle > 0 && nowT.Sub(seen) > idle) {
		_, _ = s.db.ExecContext(ctx, `DELETE FROM sessions WHERE hash=?`, h)
		return nil, ErrNotFound
	}
	if nowT.Sub(seen) > 30*time.Second {
		_, _ = s.db.ExecContext(ctx, `UPDATE sessions SET last_seen=? WHERE hash=?`, now(), h)
	}
	return &se, nil
}

// Sessions lists a user's sessions and tokens ("" for all users).
func (s *Store) Sessions(ctx context.Context, user string) ([]Session, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT hash,user,kind,name,created_at,expires_at,last_seen FROM sessions WHERE (?='' OR user=?) ORDER BY created_at DESC`, user, user)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Session{}
	for rows.Next() {
		var se Session
		var h string
		if err := rows.Scan(&h, &se.User, &se.Kind, &se.Name, &se.CreatedAt, &se.ExpiresAt, &se.LastSeen); err != nil {
			return nil, err
		}
		se.ID = h[:12]
		out = append(out, se)
	}
	return out, rows.Err()
}

// DeleteSession removes a session or token by its bearer value or by its
// 12-character id (user "" = any user).
func (s *Store) DeleteSession(ctx context.Context, user, tokOrID string) error {
	var res sql.Result
	var err error
	if len(tokOrID) == 12 {
		res, err = s.db.ExecContext(ctx, `DELETE FROM sessions WHERE substr(hash,1,12)=? AND (?='' OR user=?)`, tokOrID, user, user)
	} else {
		res, err = s.db.ExecContext(ctx, `DELETE FROM sessions WHERE hash=? AND (?='' OR user=?)`, tokenHash(tokOrID), user, user)
	}
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// --- settings (LDAP configuration, policies) ---

// Setting returns a stored setting ("" if unset).
func (s *Store) Setting(ctx context.Context, name string) (string, error) {
	var v string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM settings WHERE name=?`, name).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return v, err
}

// SetState stores what the controller itself remembers between two jobs. It
// is not audited, since nobody decided it.
func (s *Store) SetState(ctx context.Context, name, value string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO settings(name,value) VALUES(?,?) ON CONFLICT(name) DO UPDATE SET value=excluded.value`, name, value)
	return err
}

// PutSetting stores a setting (audited without its value).
func (s *Store) PutSetting(ctx context.Context, name, value, actor string) error {
	if err := s.SetState(ctx, name, value); err != nil {
		return err
	}
	return s.Audit(ctx, actor, "setting.put", name, strconv.Itoa(len(value))+" bytes")
}

// PutSealedSetting stores a setting encrypted with the master key (for
// example the LDAP bind password). An empty value removes it.
func (s *Store) PutSealedSetting(ctx context.Context, name, value, actor string) error {
	if value == "" {
		_, err := s.db.ExecContext(ctx, `DELETE FROM settings WHERE name=?`, "sealed/"+name)
		return err
	}
	nonce := make([]byte, s.aes.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	ct := s.aes.Seal(nil, nonce, []byte(value), []byte("setting/"+name))
	return s.PutSetting(ctx, "sealed/"+name, base64.StdEncoding.EncodeToString(append(nonce, ct...)), actor)
}

// SealedSetting returns a setting stored with PutSealedSetting ("" if unset).
func (s *Store) SealedSetting(ctx context.Context, name string) (string, error) {
	v, err := s.Setting(ctx, "sealed/"+name)
	if err != nil || v == "" {
		return "", err
	}
	b, err := base64.StdEncoding.DecodeString(v)
	if err != nil || len(b) < s.aes.NonceSize() {
		return "", fmt.Errorf("store: sealed setting %s is damaged", name)
	}
	n := s.aes.NonceSize()
	pt, err := s.aes.Open(nil, b[:n], b[n:], []byte("setting/"+name))
	if err != nil {
		return "", fmt.Errorf("store: sealed setting %s: %w", name, err)
	}
	return string(pt), nil
}

// Unlock clears a user's failed-login count and lockout.
func (s *Store) Unlock(ctx context.Context, name string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE users SET failed=0, locked_until='' WHERE name=?`, name)
	return err
}
