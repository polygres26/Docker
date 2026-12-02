package com.sayonora.warp.orawire.session;

import com.sayonora.warp.orawire.ttc.ColumnMetadata;
import java.util.List;

/** The rows of one query that the client has not been sent yet, and the columns to encode them with. */
final class OpenResult {

    private final List<ColumnMetadata> columns;
    private List<List<Object>> rows;
    private int position;

    OpenResult(List<ColumnMetadata> columns, List<List<Object>> rows) {
        this.columns = columns;
        this.rows = rows;
    }

    List<ColumnMetadata> columns() {
        return columns;
    }

    int remaining() {
        return rows.size() - position;
    }

    List<Object> next() {
        List<Object> row = rows.get(position++);
        if (position == rows.size()) {
            // Let go of them all at once; the list itself is not ours to change (the result cache may share it).
            rows = List.of();
            position = 0;
        }
        return row;
    }

    /** How many rows this result still keeps in memory. */
    int heldRows() {
        return rows.size();
    }
}
