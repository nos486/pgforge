package chaos

import (
	"bytes"
	"encoding/csv"
	"io"
	"strings"
)

// PgRWUp lists the servers UP in HAProxy's pg_rw backend from its CSV
// stats (";csv" of the stats page).
func PgRWUp(csvBody []byte) []string {
	rd := csv.NewReader(bytes.NewReader(bytes.TrimPrefix(csvBody, []byte("# "))))
	rd.FieldsPerRecord = -1
	head, err := rd.Read()
	if err != nil {
		return nil
	}
	col := map[string]int{}
	for i, h := range head {
		col[h] = i
	}
	px, sv, st := col["pxname"], col["svname"], col["status"]
	var up []string
	for {
		row, err := rd.Read()
		if err == io.EOF {
			return up
		}
		if err != nil || len(row) <= st || len(row) <= sv || len(row) <= px {
			continue
		}
		if row[px] == "pg_rw" && row[sv] != "FRONTEND" && row[sv] != "BACKEND" && strings.HasPrefix(row[st], "UP") {
			up = append(up, row[sv])
		}
	}
}
