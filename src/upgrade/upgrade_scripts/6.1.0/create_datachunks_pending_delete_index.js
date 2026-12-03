/* Copyright (C) 2026 NooBaa */
"use strict";

const time_utils = require('../../../util/time_utils');
const data_chunk_indexes = require('../../../server/object_services/schemas/data_chunk_indexes');
const db_client_mod = require('../../../util/db_client');
const { build_create_index_sql } = require('../../../util/postgres_client');

const INDEX_NAME = 'pending_delete';

/**
 * ObjectsReclaimer's phase 5 sweep reads the oldest chunks stamped pending_delete.
 * That read must be an index scan, so the index has to exist before the reclaimer
 * runs on an upgraded system.
 *
 * The index is partial on (pending_delete exists AND deleted is null). No chunk on
 * an existing system carries pending_delete yet, so the index starts out empty and
 * the build is immediate. db_client.connect() also creates missing db_indexes at
 * startup, so this script is usually a no-op - it is here so the index is created
 * even if the upgrade runs before any process has bootstrapped the new schema.
 *
 * @param {Object} params
 * @param {any} params.dbg
 * @param {any} [params.db_client]
 * @param {string} [params.table_name]
 */
async function run({ dbg, db_client = db_client_mod, table_name = 'datachunks' }) {
    try {
        const millistamp = time_utils.millistamp();

        const index = data_chunk_indexes.find(idx => idx.options?.name === INDEX_NAME);
        if (!index) throw new Error(`datachunks index ${INDEX_NAME} is missing from data_chunk_indexes`);

        const idx_str = build_create_index_sql(table_name, index);
        dbg.log0('create_datachunks_pending_delete_index: Creating index:', idx_str);
        try {
            await db_client.instance().executeSQL(idx_str, [], { preferred_pool: 'md' });
        } catch (/** @type {any} */ err) {
            // 42P07 = duplicate_table/index - already created by the startup bootstrap
            if (err.code !== '42P07') throw err;
            dbg.log0('create_datachunks_pending_delete_index: index already exists, nothing to do');
        }

        dbg.log0('Executed upgrade script for creating the datachunks pending_delete index',
            'took', time_utils.millitook(millistamp));
    } catch (err) {
        dbg.error('Failed creating the datachunks pending_delete index:', err);
        throw err;
    }
}

module.exports = {
    run,
    description: 'Create the datachunks pending_delete index used by the objects reclaimer chunk sweep',
};
