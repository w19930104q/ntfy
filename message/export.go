package message

import (
	"context"
	"fmt"

	"heckel.io/ntfy/v2/model"
)

// DefaultExportBatchSize bounds how many rows are fetched in one keyset page. The export
// callback streams each message immediately, so the process never materializes the complete
// result set.
const DefaultExportBatchSize = 500

// ExportMessageHandler receives one exported message in chronological order. Implementations
// must not retain the message beyond the callback unless they copy the fields they need.
type ExportMessageHandler func(*model.Message) error

// StreamExportMessages streams published messages for one topic whose Unix-second publication
// time is in [start, end]. Pagination uses (time, internal row id), which is stable for equal
// timestamps and avoids OFFSET scans. The returned count is the number of handled rows.
func (c *Cache) StreamExportMessages(ctx context.Context, topic string, start, end int64, batchSize int, handle ExportMessageHandler) (int, error) {
	if start < 0 || end < start {
		return 0, fmt.Errorf("invalid export time range: start=%d end=%d", start, end)
	}
	if batchSize <= 0 {
		batchSize = DefaultExportBatchSize
	}

	var cursorTime, cursorRowID int64
	count := 0
	for {
		if err := ctx.Err(); err != nil {
			return count, err
		}
		rows, err := c.db.ReadOnly().QueryContext(
			ctx,
			c.queries.selectExportMessages,
			topic,
			start,
			end,
			cursorTime,
			cursorTime,
			cursorRowID,
			batchSize,
		)
		if err != nil {
			return count, err
		}

		// Read one bounded page and close the rows before invoking the callback. The callback
		// writes to the ZIP/HTTP response and may do attachment I/O; keeping the SQL result set
		// open during that work would hold a database read lock/statement for the whole transfer.
		page := make([]*model.Message, 0, batchSize)
		var rowID int64
		for rows.Next() {
			m, err := readMessage(rows, &rowID)
			if err != nil {
				_ = rows.Close()
				return count, err
			}
			cursorTime = m.Time
			cursorRowID = rowID
			page = append(page, m)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return count, err
		}
		if err := rows.Close(); err != nil {
			return count, err
		}
		for _, m := range page {
			if err := handle(m); err != nil {
				return count, err
			}
			count++
		}
		if len(page) < batchSize {
			return count, nil
		}
	}
}
