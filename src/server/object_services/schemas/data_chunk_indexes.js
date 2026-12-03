/* Copyright (C) 2016 NooBaa */
'use strict';

module.exports = [{
        postgres: true,
        fields: {
            _id: -1,
        },
        options: {
            // iterate_all_chunks
            name: 'id_desc',
            partialFilterExpression: {
                deleted: null,
            }
        }
    },
    {
        fields: {
            dedup_key: 1,
            system: 1,
            bucket: 1
        },
        options: {
            unique: false,
            partialFilterExpression: {
                dedup_key: { $exists: true }
            }
        }
    },
    {
        fields: {
            tier: 1,
            tier_lru: -1,
        },
        options: {
            name: 'tiering_index',
            unique: false,
            partialFilterExpression: {
                deleted: null,
                tier: { $exists: true },
                tier_lru: { $exists: true },
            }
        }
    },
    {
        // find_chunks_pending_delete(): the reclaimer's phase 5 sweep reads the
        // oldest stamped chunks. Partial on (pending_delete exists AND live), so
        // the index holds only chunks that are actually waiting to be deleted -
        // a handful of entries on a quiet system, instead of one entry per chunk.
        // The indexed expression is the ISO-8601 date string, which sorts
        // chronologically as text, so ORDER BY on it needs no cast.
        fields: {
            pending_delete: 1,
        },
        options: {
            unique: false,
            name: 'pending_delete',
            partialFilterExpression: {
                pending_delete: { $exists: true },
                deleted: null,
            }
        }
    },
    {
        // aggregate_chunks_by_delete_dates()
        fields: {
            deleted: 1,
        },
        options: {
            unique: false,
            name: "aggregate_by_delete_dates",
            partialFilterExpression: {
                deleted: { $exists: true }
            }
        }
    }
];
