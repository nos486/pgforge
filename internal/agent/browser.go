package agent

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"
)

// Database browser. SQL typed in the panel never runs as the superuser: it
// runs on a real login of one of two roles, so RESET ROLE leads nowhere.
//
//   - BrowseReadRole is a member of pg_read_all_data and cannot write.
//   - BrowseWriteRole also has pg_write_all_data and the roles that own the
//     databases, so it can change tables as their owner can.
//
// The controller makes the passwords, keeps them in memory only and sends
// them with each request. Statements use the extended protocol, which takes
// exactly one statement, inside a transaction the agent opens and closes.

// Roles of the database browser.
const (
	BrowseReadRole  = "pgforge_browse_read"
	BrowseWriteRole = "pgforge_browse_write"
)

// Limits of one browser statement.
const (
	browseMaxRows    = 5000
	browseMaxBytes   = 8 << 20
	browseMaxCell    = 64 << 10
	browsePageCell   = 2 << 10
	browseMaxMessage = 32 << 20
	browseMaxTimeout = 300
)

// BrowseLogin is how the agent signs in to PostgreSQL on its own node.
type BrowseLogin struct {
	Port     int    `json:"port"`
	Password string `json:"password"`
	Database string `json:"database"`
}

// BrowseQuery is one statement typed by a user.
type BrowseQuery struct {
	Login      BrowseLogin `json:"login"`
	SQL        string      `json:"sql"`
	Write      bool        `json:"write"`
	MaxRows    int         `json:"max_rows"`
	TimeoutSec int         `json:"timeout_seconds"`
}

// BrowseColumn is one result column.
type BrowseColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// BrowseResult is the answer of a statement. Cells are PostgreSQL's text
// form, null for NULL.
type BrowseResult struct {
	Columns    []BrowseColumn `json:"columns"`
	Rows       [][]*string    `json:"rows"`
	Cut        [][2]int       `json:"cut,omitempty"` // [row, column] of shortened cells
	Truncated  bool           `json:"truncated"`     // more rows exist
	Command    string         `json:"command"`
	Affected   int64          `json:"affected"`
	DurationMS int64          `json:"duration_ms"`
	Notices    []string       `json:"notices,omitempty"`
}

// BrowseFilter is one condition of a table page.
type BrowseFilter struct {
	Column string `json:"column"`
	Op     string `json:"op"`
	Value  string `json:"value"`
}

// BrowseRows asks for one page of a table.
type BrowseRows struct {
	Login   BrowseLogin    `json:"login"`
	Schema  string         `json:"schema"`
	Table   string         `json:"table"`
	Sort    string         `json:"sort,omitempty"`
	Desc    bool           `json:"desc,omitempty"`
	Filters []BrowseFilter `json:"filters,omitempty"`
	Limit   int            `json:"limit"`
	Offset  int            `json:"offset"`
}

// BrowseChange inserts, updates or deletes one row. Key is the primary key,
// Old the values the user saw: a row somebody else changed is not overwritten.
type BrowseChange struct {
	Action string             `json:"action"` // insert | update | delete
	Key    map[string]string  `json:"key,omitempty"`
	Old    map[string]*string `json:"old,omitempty"`
	Values map[string]*string `json:"values,omitempty"`
}

// BrowseEdit applies changes to one table in one transaction.
type BrowseEdit struct {
	Login   BrowseLogin    `json:"login"`
	Schema  string         `json:"schema"`
	Table   string         `json:"table"`
	Changes []BrowseChange `json:"changes"`
}

// BrowseRead reads catalog information. What is databases, tree, table or chunks.
type BrowseRead struct {
	Login  BrowseLogin `json:"login"`
	What   string      `json:"what"`
	Schema string      `json:"schema,omitempty"`
	Table  string      `json:"table,omitempty"`
}

// browseConn signs in over the loopback address. The certificate carries the
// server's own name, not localhost, and the traffic never leaves the host.
func browseConn(ctx context.Context, l BrowseLogin, write bool, notices *[]string) (*pgconn.PgConn, error) {
	if l.Database == "" || !validName(l.Database) || l.Port < 1 || l.Port > 65535 || l.Password == "" {
		return nil, errors.New("a database, a port and a password are required")
	}
	cfg, err := pgconn.ParseConfig("host=127.0.0.1 sslmode=disable")
	if err != nil {
		return nil, err
	}
	cfg.Port, cfg.Database, cfg.Password, cfg.User = uint16(l.Port), l.Database, l.Password, BrowseReadRole
	if write {
		cfg.User = BrowseWriteRole
	}
	cfg.TLSConfig = &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12} // #nosec G402 -- loopback only
	cfg.Fallbacks = nil
	cfg.ConnectTimeout = 10 * time.Second
	cfg.RuntimeParams = map[string]string{"application_name": "pgforge-browser", "client_encoding": "UTF8"}
	cfg.OnNotice = func(_ *pgconn.PgConn, n *pgconn.Notice) {
		if notices != nil && len(*notices) < 50 {
			*notices = append(*notices, n.Severity+": "+n.Message)
		}
	}
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	conn.Frontend().SetMaxBodyLen(browseMaxMessage)
	return conn, nil
}

// browseTx opens a transaction, runs fn and commits (write) or rolls back.
// The first SELECT takes the snapshot: after it PostgreSQL refuses to turn a
// read-only transaction into a writing one.
func browseTx(ctx context.Context, l BrowseLogin, write bool, timeout int, notices *[]string, fn func(context.Context, *pgconn.PgConn) error) error {
	if timeout < 1 || timeout > browseMaxTimeout {
		return fmt.Errorf("the time limit must be 1 to %d seconds", browseMaxTimeout)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(timeout+15)*time.Second)
	defer cancel()
	conn, err := browseConn(ctx, l, write, notices)
	if err != nil {
		return err
	}
	defer func() {
		cctx, c := context.WithTimeout(context.Background(), 3*time.Second)
		defer c()
		_ = conn.Close(cctx)
	}()
	mode := "READ ONLY"
	if write {
		mode = "READ WRITE"
	}
	head := fmt.Sprintf(`BEGIN %s; SET LOCAL statement_timeout = '%ds'; SET LOCAL lock_timeout = '3s';
SET LOCAL idle_in_transaction_session_timeout = '30s'; SELECT 1`, mode, timeout)
	if _, err := conn.Exec(ctx, head).ReadAll(); err != nil {
		return err
	}
	if err := fn(ctx, conn); err != nil {
		return err // closing the connection rolls back
	}
	if conn.IsClosed() {
		return nil // a read that stopped at the row limit
	}
	if conn.TxStatus() != 'T' {
		return errors.New("BEGIN, COMMIT and ROLLBACK cannot be used here: every statement is its own transaction")
	}
	end := "ROLLBACK"
	if write {
		end = "COMMIT"
	}
	_, err = conn.Exec(ctx, end).ReadAll()
	return err
}

// browseRun sends one statement and reads at most maxRows rows. A read is
// stopped at the limit; a write runs to its end and the rest is not kept.
func browseRun(ctx context.Context, conn *pgconn.PgConn, sql string, args [][]byte, write bool, maxRows, maxCell int, res *BrowseResult) error {
	rr := conn.ExecParams(ctx, sql, args, nil, nil, nil)
	res.Columns, res.Rows = []BrowseColumn{}, [][]*string{}
	size := 0
	var oids []uint32
	for rr.NextRow() {
		if len(res.Rows) >= maxRows || size >= browseMaxBytes {
			res.Truncated = true
			if write {
				continue
			}
			cctx, c := context.WithTimeout(ctx, 3*time.Second)
			_ = conn.CancelRequest(cctx)
			c()
			break
		}
		row := make([]*string, len(rr.Values()))
		for i, v := range rr.Values() {
			if v == nil {
				continue
			}
			s := string(v)
			if len(s) > maxCell {
				n := maxCell
				for n > 0 && !utf8.RuneStart(s[n]) {
					n--
				}
				s = strings.Clone(s[:n])
				res.Cut = append(res.Cut, [2]int{len(res.Rows), i})
			}
			size += len(s)
			row[i] = &s
		}
		res.Rows = append(res.Rows, row)
	}
	for _, f := range rr.FieldDescriptions() {
		res.Columns = append(res.Columns, BrowseColumn{Name: f.Name})
		oids = append(oids, f.DataTypeOID)
	}
	tag, err := rr.Close()
	if res.Truncated && !write {
		res.Command = "SELECT"
		cctx, c := context.WithTimeout(context.Background(), 3*time.Second)
		defer c()
		_ = conn.Close(cctx)
		return nil
	}
	if err != nil {
		return err
	}
	res.Command, res.Affected = tag.String(), tag.RowsAffected()
	if conn.TxStatus() == 'T' && len(oids) > 0 {
		typeNames(ctx, conn, oids, res.Columns)
	}
	return nil
}

// typeNames fills the column types; a failure leaves them empty.
func typeNames(ctx context.Context, conn *pgconn.PgConn, oids []uint32, cols []BrowseColumn) {
	parts := make([]string, len(oids))
	for i, o := range oids {
		parts[i] = strconv.FormatUint(uint64(o), 10)
	}
	r := conn.ExecParams(ctx, "SELECT pg_catalog.format_type(o, NULL) FROM pg_catalog.unnest($1::oid[]) WITH ORDINALITY AS t(o, n) ORDER BY n",
		[][]byte{[]byte("{" + strings.Join(parts, ",") + "}")}, nil, nil, nil).Read()
	if r.Err != nil || len(r.Rows) != len(cols) {
		return
	}
	for i := range cols {
		cols[i].Type = string(r.Rows[i][0])
	}
}

var createStmt = regexp.MustCompile(`(?is)^(\s|--[^\n]*(\n|$)|/\*.*?\*/)*create\s`)

// Query runs one statement typed by a user.
func (o *Ops) Query(ctx context.Context, q BrowseQuery) (*BrowseResult, error) {
	if strings.TrimSpace(q.SQL) == "" || len(q.SQL) > 1<<20 || strings.ContainsRune(q.SQL, 0) {
		return nil, errors.New("enter one SQL statement (at most 1 MB)")
	}
	if q.MaxRows < 1 || q.MaxRows > browseMaxRows {
		return nil, fmt.Errorf("the row limit must be 1 to %d", browseMaxRows)
	}
	res := &BrowseResult{}
	start := time.Now()
	err := browseTx(ctx, q.Login, q.Write, q.TimeoutSec, &res.Notices, func(ctx context.Context, conn *pgconn.PgConn) error {
		if q.Write && createStmt.MatchString(q.SQL) {
			if err := actAsOwner(ctx, conn); err != nil {
				return err
			}
		}
		return browseRun(ctx, conn, q.SQL, nil, q.Write, q.MaxRows, browseMaxCell, res)
	})
	res.DurationMS = time.Since(start).Milliseconds()
	if err != nil {
		return nil, browseErr(err)
	}
	return res, nil
}

// actAsOwner makes CREATE statements give the new object to the owner of the
// database, so the application can use it. When the owner is a superuser the
// browser role keeps the object.
func actAsOwner(ctx context.Context, conn *pgconn.PgConn) error {
	r := conn.ExecParams(ctx, `SELECT pg_catalog.pg_get_userbyid(datdba) FROM pg_catalog.pg_database
WHERE datname = pg_catalog.current_database() AND pg_catalog.pg_has_role(datdba, 'SET')`, nil, nil, nil, nil).Read()
	if r.Err != nil || len(r.Rows) == 0 {
		return r.Err
	}
	_, err := conn.Exec(ctx, "SET LOCAL ROLE "+quoteIdent(string(r.Rows[0][0]))).ReadAll()
	return err
}

// browseErr keeps what a person needs from a PostgreSQL error.
func browseErr(err error) error {
	var pe *pgconn.PgError
	if !errors.As(err, &pe) {
		return err
	}
	m := pe.Message
	if pe.Detail != "" {
		m += ". " + strings.TrimSuffix(pe.Detail, ".")
	}
	if pe.Hint != "" {
		m += ". Hint: " + strings.TrimSuffix(pe.Hint, ".")
	}
	if pe.Position > 0 {
		m += fmt.Sprintf(" (at character %d)", pe.Position)
	}
	return fmt.Errorf("%s [%s]", m, pe.Code)
}

func relName(schema, table string) (string, error) {
	if schema == "" || table == "" || !validName(schema) || !validName(table) {
		return "", errors.New("a schema and a table are required")
	}
	return quoteIdent(schema) + "." + quoteIdent(table), nil
}

var filterOps = map[string]string{"=": "=", "<>": "<>", "<": "<", "<=": "<=", ">": ">", ">=": ">="}

// RowsSQL builds the statement of one table page. It asks for one row more
// than the page, which tells whether a next page exists. Nothing is counted.
func RowsSQL(q BrowseRows) (string, [][]byte, error) {
	rel, err := relName(q.Schema, q.Table)
	if err != nil {
		return "", nil, err
	}
	if q.Limit < 1 || q.Limit > 1000 || q.Offset < 0 || q.Offset > 100000 {
		return "", nil, errors.New("a page has at most 1000 rows and starts at row 100000 at most; use a filter to go further")
	}
	var b strings.Builder
	var args [][]byte
	b.WriteString("SELECT * FROM " + rel)
	for i, f := range q.Filters {
		if f.Column == "" || !validName(f.Column) || strings.ContainsRune(f.Value, 0) {
			return "", nil, fmt.Errorf("invalid filter on %q", f.Column)
		}
		if i == 0 {
			b.WriteString(" WHERE ")
		} else {
			b.WriteString(" AND ")
		}
		col := quoteIdent(f.Column)
		switch {
		case f.Op == "is null":
			b.WriteString(col + " IS NULL")
		case f.Op == "is not null":
			b.WriteString(col + " IS NOT NULL")
		case f.Op == "contains":
			args = append(args, []byte(f.Value))
			fmt.Fprintf(&b, "pg_catalog.strpos(pg_catalog.lower(%s::text), pg_catalog.lower($%d::text)) > 0", col, len(args))
		case filterOps[f.Op] != "":
			args = append(args, []byte(f.Value))
			fmt.Fprintf(&b, "%s %s $%d", col, filterOps[f.Op], len(args))
		default:
			return "", nil, fmt.Errorf("unknown filter %q", f.Op)
		}
	}
	if q.Sort != "" {
		if !validName(q.Sort) {
			return "", nil, fmt.Errorf("invalid column %q", q.Sort)
		}
		b.WriteString(" ORDER BY " + quoteIdent(q.Sort))
		if q.Desc {
			b.WriteString(" DESC")
		}
	}
	fmt.Fprintf(&b, " LIMIT %d OFFSET %d", q.Limit+1, q.Offset)
	return b.String(), args, nil
}

// Rows reads one page of a table.
func (o *Ops) Rows(ctx context.Context, q BrowseRows) (*BrowseResult, error) {
	sql, args, err := RowsSQL(q)
	if err != nil {
		return nil, err
	}
	res := &BrowseResult{}
	start := time.Now()
	err = browseTx(ctx, q.Login, false, 20, &res.Notices, func(ctx context.Context, conn *pgconn.PgConn) error {
		return browseRun(ctx, conn, sql, args, false, q.Limit+1, browsePageCell, res)
	})
	res.DurationMS = time.Since(start).Milliseconds()
	if err != nil {
		return nil, browseErr(err)
	}
	if len(res.Rows) > q.Limit {
		res.Rows, res.Truncated = res.Rows[:q.Limit], true
	}
	return res, nil
}

// ChangeSQL builds the statement of one row change.
func ChangeSQL(schema, table string, c BrowseChange) (string, [][]byte, error) {
	rel, err := relName(schema, table)
	if err != nil {
		return "", nil, err
	}
	var args [][]byte
	arg := func(v *string) string {
		if v == nil {
			args = append(args, nil)
		} else {
			args = append(args, []byte(*v))
		}
		return "$" + strconv.Itoa(len(args))
	}
	var bad error
	check := func(names []string) []string {
		for _, n := range names {
			if n == "" || !validName(n) {
				bad = fmt.Errorf("invalid column %q", n)
			}
		}
		return names
	}
	where := func() string {
		var parts []string
		for _, k := range check(sortedKeysOf(c.Key)) {
			v := c.Key[k]
			parts = append(parts, quoteIdent(k)+" = "+arg(&v))
		}
		for _, k := range check(sortedKeysOf(c.Old)) {
			// The text form also compares types without an equality operator (json).
			parts = append(parts, quoteIdent(k)+"::text IS NOT DISTINCT FROM "+arg(c.Old[k])+"::text")
		}
		return " WHERE " + strings.Join(parts, " AND ")
	}
	if c.Action != "insert" && len(c.Key) == 0 {
		return "", nil, errors.New("the primary key of the row is required")
	}
	var sql string
	switch c.Action {
	case "insert":
		var cols, vals []string
		for _, k := range check(sortedKeysOf(c.Values)) {
			cols, vals = append(cols, quoteIdent(k)), append(vals, arg(c.Values[k]))
		}
		sql = "INSERT INTO " + rel + " DEFAULT VALUES"
		if len(cols) > 0 {
			sql = "INSERT INTO " + rel + " (" + strings.Join(cols, ", ") + ") VALUES (" + strings.Join(vals, ", ") + ")"
		}
	case "update":
		var set []string
		for _, k := range check(sortedKeysOf(c.Values)) {
			set = append(set, quoteIdent(k)+" = "+arg(c.Values[k]))
		}
		if len(set) == 0 {
			return "", nil, errors.New("no changed values")
		}
		sql = "UPDATE " + rel + " SET " + strings.Join(set, ", ") + where()
	case "delete":
		sql = "DELETE FROM " + rel + where()
	default:
		return "", nil, fmt.Errorf("unknown action %q", c.Action)
	}
	return sql, args, bad
}

// Edit applies row changes; each must hit exactly one row or nothing is saved.
func (o *Ops) Edit(ctx context.Context, e BrowseEdit) (int, error) {
	if len(e.Changes) == 0 || len(e.Changes) > 500 {
		return 0, errors.New("1 to 500 changes can be saved at once")
	}
	err := browseTx(ctx, e.Login, true, 30, nil, func(ctx context.Context, conn *pgconn.PgConn) error {
		for i, c := range e.Changes {
			sql, args, err := ChangeSQL(e.Schema, e.Table, c)
			if err != nil {
				return err
			}
			r := conn.ExecParams(ctx, sql, args, nil, nil, nil).Read()
			if r.Err != nil {
				return fmt.Errorf("change %d (%s): %w", i+1, c.Action, browseErr(r.Err))
			}
			if n := r.CommandTag.RowsAffected(); n != 1 {
				return fmt.Errorf("change %d (%s) matches %d rows instead of one: the row was changed or removed since it was loaded. Nothing was saved; refresh and try again", i+1, c.Action, n)
			}
		}
		return nil
	})
	if err != nil {
		return 0, browseErr(err)
	}
	return len(e.Changes), nil
}

func sortedKeysOf[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// Browse reads catalog information as JSON.
func (o *Ops) Browse(ctx context.Context, q BrowseRead) (json.RawMessage, error) {
	var args [][]byte
	var pick func(ts string) string
	switch q.What {
	case "databases":
		pick = func(string) string { return browseDatabasesSQL }
	case "tree":
		pick = browseTreeSQL
	case "access":
		pick = browseAccessSQL
	case "report":
		pick = browseReportSQL
	case "table", "chunks":
		rel, err := relName(q.Schema, q.Table)
		if err != nil {
			return nil, err
		}
		args = [][]byte{[]byte(rel)}
		pick = browseTableSQL
		if q.What == "chunks" {
			pick = browseChunksSQL
		}
	default:
		return nil, fmt.Errorf("unknown item %q", q.What)
	}
	var out json.RawMessage
	err := browseTx(ctx, q.Login, false, 30, nil, func(ctx context.Context, conn *pgconn.PgConn) error {
		// Only pg_catalog: an application's own function cannot shadow a built-in one.
		if _, err := conn.Exec(ctx, "SET LOCAL search_path = pg_catalog").ReadAll(); err != nil {
			return err
		}
		r := conn.ExecParams(ctx, `SELECT quote_ident(n.nspname) FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'timescaledb'`, nil, nil, nil, nil).Read()
		if r.Err != nil {
			return r.Err
		}
		ts := ""
		if len(r.Rows) == 1 {
			ts = string(r.Rows[0][0])
		}
		sql := pick(ts)
		if sql == "" {
			return errors.New("this database does not have the timescaledb extension")
		}
		r = conn.ExecParams(ctx, sql, args, nil, nil, nil).Read()
		if r.Err != nil {
			return r.Err
		}
		if len(r.Rows) != 1 || r.Rows[0][0] == nil {
			return errors.New("not found")
		}
		out = append(out, r.Rows[0][0]...)
		return nil
	})
	if err != nil {
		return nil, browseErr(err)
	}
	return out, nil
}

// browserRoutes registers the database browser endpoints.
func (s *Server) browserRoutes(mux *http.ServeMux) {
	handle(mux, "POST /v1/browser/roles", s, func(ctx context.Context, q BrowseRoles) (any, error) {
		return map[string]bool{"ok": true}, s.Ops.BrowseRoles(ctx, q)
	})
	handle(mux, "POST /v1/browser/read", s, func(ctx context.Context, q BrowseRead) (any, error) { return s.Ops.Browse(ctx, q) })
	handle(mux, "POST /v1/browser/query", s, func(ctx context.Context, q BrowseQuery) (any, error) { return s.Ops.Query(ctx, q) })
	handle(mux, "POST /v1/browser/rows", s, func(ctx context.Context, q BrowseRows) (any, error) { return s.Ops.Rows(ctx, q) })
	handle(mux, "POST /v1/browser/edit", s, func(ctx context.Context, q BrowseEdit) (any, error) {
		n, err := s.Ops.Edit(ctx, q)
		return map[string]int{"saved": n}, err
	})
	handle(mux, "POST /v1/browser/op", s, func(ctx context.Context, q TableOp) (any, error) {
		s.Log.Info("table operation", "op", q.Op, "db", q.Database, "table", q.Schema+"."+q.Table)
		return s.Ops.StartTableOp(ctx, q)
	})
	handle(mux, "POST /v1/browser/convert/plan", s, func(ctx context.Context, q ConvertRequest) (any, error) { return s.Ops.ConvertPlan(ctx, q) })
	handle(mux, "POST /v1/browser/convert/step", s, func(ctx context.Context, q ConvertRequest) (any, error) {
		s.Log.Info("table conversion", "step", q.Step, "db", q.Database, "table", q.Schema+"."+q.Table)
		return s.Ops.StartConvertStep(ctx, q)
	})
	mux.HandleFunc("GET /v1/browser/conversions", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.OpenConversions(r.Context())
		s.reply(w, r, "", out, err)
	})
	handle(mux, "POST /v1/browser/access", s, func(ctx context.Context, q SchemaAccess) (any, error) {
		s.Log.Info("schema access", "db", q.Database, "schema", q.Schema, "role", q.Role, "level", q.Level)
		return s.Ops.StartSchemaAccess(ctx, q)
	})
	mux.HandleFunc("GET /v1/browser/op/{id}", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.TableOpRun(r.PathValue("id"))
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("GET /v1/browser/space", func(w http.ResponseWriter, r *http.Request) {
		out, err := StatFS(s.root() + "/app/postgres/data/pgdata")
		s.reply(w, r, "", out, err)
	})
	handle(mux, "POST /v1/browser/op-wal", s, func(ctx context.Context, q TableOp) (any, error) { return s.Ops.TableOpWAL(ctx, q) })
	handle(mux, "POST /v1/browser/sync-rate", s, func(ctx context.Context, _ struct{}) (any, error) { return s.Ops.SyncRate(ctx) })
	mux.HandleFunc("GET /v1/browser/wal-queue", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.WALQueue(r.Context(), s.root())
		s.reply(w, r, "", out, err)
	})
}

// handle decodes a JSON body, runs fn and answers with its result.
func handle[T any](mux *http.ServeMux, pattern string, s *Server, fn func(context.Context, T) (any, error)) {
	mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		var q T
		if err := decode(r, &q); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := fn(r.Context(), q)
		s.reply(w, r, "", out, err)
	})
}

// BrowseRoles creates or refreshes the browser's database roles.
func (c *Client) BrowseRoles(ctx context.Context, q BrowseRoles) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/browser/roles", q, &out)
}

// Browse reads catalog information on the node.
func (c *Client) Browse(ctx context.Context, q BrowseRead) (json.RawMessage, error) {
	var out json.RawMessage
	return out, c.do(ctx, http.MethodPost, "/v1/browser/read", q, &out)
}

// Query runs one statement on the node.
func (c *Client) Query(ctx context.Context, q BrowseQuery) (*BrowseResult, error) {
	var out BrowseResult
	return &out, c.do(ctx, http.MethodPost, "/v1/browser/query", q, &out)
}

// Rows reads one page of a table on the node.
func (c *Client) Rows(ctx context.Context, q BrowseRows) (*BrowseResult, error) {
	var out BrowseResult
	return &out, c.do(ctx, http.MethodPost, "/v1/browser/rows", q, &out)
}

// Edit saves row changes on the node.
func (c *Client) Edit(ctx context.Context, q BrowseEdit) (int, error) {
	var out map[string]int
	err := c.do(ctx, http.MethodPost, "/v1/browser/edit", q, &out)
	return out["saved"], err
}

// StartTableOp starts a table operation on the node.
func (c *Client) StartTableOp(ctx context.Context, op TableOp) (*TableOpRun, error) {
	var out TableOpRun
	return &out, c.do(ctx, http.MethodPost, "/v1/browser/op", op, &out)
}

// ConvertPlan previews turning a table into a hypertable, or back.
func (c *Client) ConvertPlan(ctx context.Context, r ConvertRequest) (*ConvertPlan, error) {
	var out ConvertPlan
	return &out, c.do(ctx, http.MethodPost, "/v1/browser/convert/plan", r, &out)
}

// StartConvertStep starts one step of a conversion; TableOpRun follows it.
func (c *Client) StartConvertStep(ctx context.Context, r ConvertRequest) (*TableOpRun, error) {
	var out TableOpRun
	return &out, c.do(ctx, http.MethodPost, "/v1/browser/convert/step", r, &out)
}

// OpenConversions lists the unfinished table conversions of every database.
func (c *Client) OpenConversions(ctx context.Context) ([]OpenConversion, error) {
	var out []OpenConversion
	return out, c.do(ctx, http.MethodGet, "/v1/browser/conversions", nil, &out)
}

// StartSchemaAccess sets a role's rights in a schema; TableOpRun follows it.
func (c *Client) StartSchemaAccess(ctx context.Context, a SchemaAccess) (*TableOpRun, error) {
	var out TableOpRun
	return &out, c.do(ctx, http.MethodPost, "/v1/browser/access", a, &out)
}

// TableOpRun reads the state of a table operation.
func (c *Client) TableOpRun(ctx context.Context, id string) (*TableOpRun, error) {
	var out TableOpRun
	return &out, c.do(ctx, http.MethodGet, "/v1/browser/op/"+id, nil, &out)
}

// DataSpace is the space of the filesystem that holds the data directory.
func (c *Client) DataSpace(ctx context.Context) (FSUsage, error) {
	var out FSUsage
	return out, c.do(ctx, http.MethodGet, "/v1/browser/space", nil, &out)
}
