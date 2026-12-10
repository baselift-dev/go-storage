package storage

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
)

const (
	defaultObjectListV1Limit = 100
	maxObjectListV1Limit     = 1500
	defaultObjectListV2Limit = 1000
	maxObjectListV2Limit     = 1000
)

var ErrInvalidObjectListCursor = errors.New("invalid object list cursor")

// ObjectListItem is the native REST listing projection. Folder entries have a
// nil ID and metadata; object entries retain their storage.objects values.
type ObjectListItem struct {
	Name           string         `json:"name"`
	ID             *string        `json:"id"`
	UpdatedAt      *time.Time     `json:"updated_at"`
	CreatedAt      *time.Time     `json:"created_at"`
	LastAccessedAt *time.Time     `json:"last_accessed_at"`
	Metadata       map[string]any `json:"metadata"`
}

type ListObjectsV1Options struct {
	Prefix     string
	Search     string
	SortColumn string
	SortOrder  string
	Limit      int
	Offset     int
}

type ListObjectsV2Options struct {
	Prefix     string
	Delimiter  string
	Cursor     string
	SortColumn string
	SortOrder  string
	Limit      int
}

type ListObjectsV2Result struct {
	Folders       []ObjectListItem `json:"folders"`
	Objects       []ObjectListItem `json:"objects"`
	HasNext       bool             `json:"hasNext"`
	NextCursor    string           `json:"nextCursor,omitempty"`
	NextCursorKey string           `json:"nextCursorKey,omitempty"`
}

type objectListRow struct {
	item     ObjectListItem
	isFolder bool
}

// ListObjectsV1Page implements POST /object/list semantics entirely in
// PostgreSQL. A non-empty prefix denotes a folder and is normalized with a
// trailing slash before search, logical-folder collapse, sorting and offset.
func (s *Service) ListObjectsV1Page(ctx context.Context, claims auth.Claims, bucket string, options ListObjectsV1Options) ([]ObjectListItem, error) {
	prefix := normalizeObjectListV1Prefix(options.Prefix)
	column, order := normalizeObjectListSort(options.SortColumn, options.SortOrder, true)
	limit := options.Limit
	if limit <= 0 {
		limit = defaultObjectListV1Limit
	}
	if limit > maxObjectListV1Limit {
		limit = maxObjectListV1Limit
	}
	offset := options.Offset
	if offset < 0 {
		offset = 0
	}

	orderBy := objectListV1Order(column, order)
	query := `
with candidates as (
  select id::text,updated_at,created_at,last_accessed_at,metadata,
    substr(name,char_length($2)+1) as relative_name
  from storage.objects
  where bucket_id=$1
    and lower(name) collate "C" like lower($3) collate "C" escape '\'
), projected as (
  select id,updated_at,created_at,last_accessed_at,metadata,
    split_part(relative_name,'/',1) as entry_name,
    strpos(relative_name,'/') > 0 as is_folder
  from candidates
  where relative_name <> ''
), folders as (
  select null::text as id,entry_name as name,
    null::timestamptz as updated_at,null::timestamptz as created_at,
    null::timestamptz as last_accessed_at,null::jsonb as metadata,true as is_folder
  from projected where is_folder group by entry_name
), leaves as (
  select id,entry_name as name,updated_at,created_at,last_accessed_at,metadata,false as is_folder
  from projected where not is_folder
), logical_entries as (
  select * from folders union all select * from leaves
)
select id,name,updated_at,created_at,last_accessed_at,metadata,is_folder
from logical_entries
order by ` + orderBy + `
limit $4 offset $5`

	rows := make([]objectListRow, 0, limit)
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		var err error
		rows, err = queryObjectListRows(ctx, tx, query,
			bucket, prefix, escapeLike(prefix+options.Search)+"%", limit, offset)
		return err
	})
	if err != nil {
		return nil, normalizeError(err)
	}
	result := make([]ObjectListItem, 0, len(rows))
	for _, row := range rows {
		result = append(result, row.item)
	}
	return result, nil
}

// ListObjectsV2Page returns one keyset page for POST /object/list-v2. LIMIT is
// applied after optional delimiter projection, so one large folder consumes a
// single logical entry and cannot starve later keys. Cursor state overrides
// request sort fields exactly as native continuation tokens do.
func (s *Service) ListObjectsV2Page(ctx context.Context, claims auth.Claims, bucket string, options ListObjectsV2Options) (ListObjectsV2Result, error) {
	limit := options.Limit
	if limit <= 0 {
		limit = defaultObjectListV2Limit
	}
	if limit > maxObjectListV2Limit {
		limit = maxObjectListV2Limit
	}
	column, order := normalizeObjectListSort(options.SortColumn, options.SortOrder, false)
	afterName := ""
	var afterTime time.Time
	if options.Cursor != "" {
		cursor, err := decodeObjectListCursor(options.Cursor)
		if err != nil {
			return ListObjectsV2Result{}, err
		}
		afterName = cursor.StartAfter
		column, order = normalizeObjectListSort(cursor.SortColumn, cursor.SortOrder, false)
		if column != "name" {
			if cursor.SortColumnAfter == "" {
				return ListObjectsV2Result{}, fmt.Errorf("%w: timestamp is missing", ErrInvalidObjectListCursor)
			}
			parsed, err := time.Parse(time.RFC3339Nano, cursor.SortColumnAfter)
			if err != nil {
				return ListObjectsV2Result{}, fmt.Errorf("%w: timestamp is invalid", ErrInvalidObjectListCursor)
			}
			afterTime = parsed
		}
	}

	query, args := objectListV2Query(bucket, options.Prefix, options.Delimiter, afterName, afterTime, column, order, limit+1)
	rows := make([]objectListRow, 0, limit+1)
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		var err error
		rows, err = queryObjectListRows(ctx, tx, query, args...)
		return err
	})
	if err != nil {
		return ListObjectsV2Result{}, normalizeError(err)
	}

	result := ListObjectsV2Result{
		Folders: make([]ObjectListItem, 0),
		Objects: make([]ObjectListItem, 0),
		HasNext: len(rows) > limit,
	}
	if result.HasNext {
		rows = rows[:limit]
	}
	for _, row := range rows {
		if row.isFolder {
			// Native continuation tokens use the common-prefix key without its
			// delimiter, while the REST response renders folders with it.
			if options.Delimiter != "" && !strings.HasSuffix(row.item.Name, options.Delimiter) {
				row.item.Name += options.Delimiter
			}
			result.Folders = append(result.Folders, row.item)
		} else {
			result.Objects = append(result.Objects, row.item)
		}
	}
	if result.HasNext && len(rows) != 0 {
		last := rows[len(rows)-1].item
		cursor := objectListCursor{StartAfter: last.Name, SortOrder: order, SortColumn: column}
		if column == "created_at" && last.CreatedAt != nil {
			cursor.SortColumnAfter = objectListCursorTime(*last.CreatedAt)
		}
		if column == "updated_at" && last.UpdatedAt != nil {
			cursor.SortColumnAfter = objectListCursorTime(*last.UpdatedAt)
		}
		encoded, err := encodeObjectListCursor(cursor)
		if err != nil {
			return ListObjectsV2Result{}, err
		}
		result.NextCursor = encoded
		result.NextCursorKey = last.Name
	}
	return result, nil
}

func objectListV2Query(bucket, prefix, delimiter, afterName string, afterTime time.Time, column, order string, limit int) (string, []any) {
	pattern := escapeLike(prefix) + "%"
	var query string
	var args []any
	var cursorParameter, timeParameter, limitParameter int
	if delimiter == "" {
		query = `
with logical_entries as (
  select id::text,name,updated_at,created_at,last_accessed_at,metadata,false as is_folder
  from storage.objects
  where bucket_id=$1 and name collate "C" like $2 collate "C" escape '\'
)`
		args = []any{bucket, pattern, afterName}
		cursorParameter = 3
	} else {
		folderUpdated := "null::timestamptz"
		folderCreated := "null::timestamptz"
		if column != "name" {
			// Native prefixes use the oldest child creation time for both
			// timestamp sort columns.
			folderUpdated = "min(created_at)"
			folderCreated = "min(created_at)"
		}
		query = `
with projected as (
  select id::text,name,updated_at,created_at,last_accessed_at,metadata,
    case when strpos(substr(name,char_length($2)+1),$3) > 0 then
      $2 || substr(substr(name,char_length($2)+1),1,
        strpos(substr(name,char_length($2)+1),$3)+char_length($3)-1)
    else name end as entry_name,
    strpos(substr(name,char_length($2)+1),$3) > 0 as is_folder
  from storage.objects
  where bucket_id=$1 and name collate "C" like $4 collate "C" escape '\'
), folders as (
  select null::text as id,
    left(entry_name,char_length(entry_name)-char_length($3)) as name,
    ` + folderUpdated + ` as updated_at,
    ` + folderCreated + ` as created_at,null::timestamptz as last_accessed_at,
    null::jsonb as metadata,true as is_folder
  from projected where is_folder group by entry_name
), leaves as (
  select id,entry_name as name,updated_at,created_at,last_accessed_at,metadata,false as is_folder
  from projected where not is_folder
), logical_entries as (
  select * from folders union all select * from leaves
)`
		args = []any{bucket, prefix, delimiter, pattern, afterName}
		cursorParameter = 5
	}

	operator := ">"
	if order == "desc" {
		operator = "<"
	}
	var cursorPredicate, orderBy string
	if column == "name" {
		limitParameter = len(args) + 1
		args = append(args, limit)
		cursorPredicate = fmt.Sprintf("($%d='' or name collate \"C\" %s $%d collate \"C\")", cursorParameter, operator, cursorParameter)
		orderBy = fmt.Sprintf("name collate \"C\" %s", order)
	} else {
		args = append(args, afterTime)
		timeParameter = len(args)
		args = append(args, limit)
		limitParameter = len(args)
		timestamp := fmt.Sprintf("date_trunc('milliseconds',%s)", column)
		cursorPredicate = fmt.Sprintf("($%d='' or row(%s,name collate \"C\") %s row($%d,$%d collate \"C\"))",
			cursorParameter, timestamp, operator, timeParameter, cursorParameter)
		orderBy = fmt.Sprintf("coalesce(%s,'epoch'::timestamptz) %s,name collate \"C\" %s", timestamp, order, order)
	}
	query += fmt.Sprintf(`
select id,name,updated_at,created_at,last_accessed_at,metadata,is_folder
from logical_entries
where %s
order by %s
limit $%d`, cursorPredicate, orderBy, limitParameter)
	return query, args
}

func objectListV1Order(column, order string) string {
	if column == "name" {
		return fmt.Sprintf("lower(name) collate \"C\" %s,name collate \"C\" %s,is_folder desc", order, order)
	}
	return fmt.Sprintf(`is_folder desc,
case when is_folder then lower(name) end collate "C" %s,
case when not is_folder then %s end %s nulls last,
case when not is_folder then name end collate "C" %s`, order, column, order, order)
}

func normalizeObjectListV1Prefix(prefix string) string {
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		return prefix + "/"
	}
	return prefix
}

func normalizeObjectListSort(column, order string, v1 bool) (string, string) {
	column = strings.ToLower(column)
	switch column {
	case "created_at", "updated_at":
	case "last_accessed_at":
		if !v1 {
			column = "name"
		}
	case "name":
	default:
		column = "name"
	}
	if strings.ToLower(order) != "desc" {
		order = "asc"
	} else {
		order = "desc"
	}
	return column, order
}

func queryObjectListRows(ctx context.Context, tx pgx.Tx, query string, args ...any) ([]objectListRow, error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]objectListRow, 0)
	for rows.Next() {
		var row objectListRow
		var metadata []byte
		if err := rows.Scan(
			&row.item.ID, &row.item.Name, &row.item.UpdatedAt, &row.item.CreatedAt,
			&row.item.LastAccessedAt, &metadata, &row.isFolder,
		); err != nil {
			return nil, err
		}
		if len(metadata) != 0 && string(metadata) != "null" {
			if err := json.Unmarshal(metadata, &row.item.Metadata); err != nil {
				return nil, err
			}
		}
		result = append(result, row)
	}
	return result, rows.Err()
}

type objectListCursor struct {
	StartAfter      string
	SortOrder       string
	SortColumn      string
	SortColumnAfter string
}

func encodeObjectListCursor(cursor objectListCursor) (string, error) {
	for _, value := range []string{cursor.StartAfter, cursor.SortOrder, cursor.SortColumn, cursor.SortColumnAfter} {
		if strings.ContainsAny(value, "\r\n") {
			return "", fmt.Errorf("%w: newline is not supported", ErrInvalidObjectListCursor)
		}
	}
	parts := []string{"l:" + cursor.StartAfter}
	if cursor.SortOrder != "" {
		parts = append(parts, "o:"+cursor.SortOrder)
	}
	if cursor.SortColumn != "" {
		parts = append(parts, "c:"+cursor.SortColumn)
	}
	if cursor.SortColumnAfter != "" {
		parts = append(parts, "a:"+cursor.SortColumnAfter)
	}
	return base64.StdEncoding.EncodeToString([]byte(strings.Join(parts, "\n"))), nil
}

func decodeObjectListCursor(encoded string) (objectListCursor, error) {
	if len(encoded) > 16<<10 {
		return objectListCursor{}, ErrInvalidObjectListCursor
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		decoded, err = base64.RawStdEncoding.DecodeString(encoded)
	}
	if err != nil || len(decoded) == 0 {
		return objectListCursor{}, ErrInvalidObjectListCursor
	}
	cursor := objectListCursor{SortOrder: "asc"}
	for _, part := range strings.Split(string(decoded), "\n") {
		if len(part) < 2 || part[1] != ':' {
			return objectListCursor{}, ErrInvalidObjectListCursor
		}
		switch part[0] {
		case 'l':
			cursor.StartAfter = part[2:]
		case 'o':
			cursor.SortOrder = part[2:]
		case 'c':
			cursor.SortColumn = part[2:]
		case 'a':
			cursor.SortColumnAfter = part[2:]
		default:
			return objectListCursor{}, ErrInvalidObjectListCursor
		}
	}
	if cursor.StartAfter == "" {
		return objectListCursor{}, ErrInvalidObjectListCursor
	}
	return cursor, nil
}

func objectListCursorTime(value time.Time) string {
	return value.UTC().Truncate(time.Millisecond).Format("2006-01-02T15:04:05.000Z")
}
