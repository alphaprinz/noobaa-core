/* Copyright (C) 2016 NooBaa */
'use strict';

/** @typedef {typeof import('../../sdk/nb')} nb */

const config = require('../../../config');
const dbg = require('../../util/debug_module')(__filename);
const db_client = require('../../util/db_client');
const MDStore = require('../object_services/md_store').MDStore;
const system_store = require('../system_services/system_store').get_instance();
const system_utils = require('../utils/system_utils');
const map_deleter = require('../object_services/map_deleter');
const auth_server = require('../common_services/auth_server');
const deep_archive_utils = require('../../util/deep_archive_utils');
const P = require('../../util/promise');

class ObjectsReclaimer {

    constructor({ name, client }) {
        this.name = name;
        this.client = client;
    }

    /**
     * Reclaims deleted objects and returns the delay until the next run.
     * Expired restores and transition source copies are handled by LifecycleReclaimer.
     */
    async run_batch() {
        if (!this._can_run()) return;

        const objects_result = await this.reclaim_deleted_objects();
        // The chunk sweep runs on every cycle, busy or idle: chunks stamped by an
        // earlier cycle only become deletable once the grace period has passed, so
        // there is always work to finish after the object queue has drained.
        const sweep_result = await this.sweep_pending_delete_chunks();

        const had_errors = objects_result.had_errors || sweep_result.had_errors;
        const had_work = objects_result.had_work || sweep_result.had_work;
        if (had_errors) return config.OBJECT_RECLAIMER_ERROR_DELAY;
        if (had_work) return config.OBJECT_RECLAIMER_BATCH_DELAY;
        return config.OBJECT_RECLAIMER_EMPTY_DELAY;
    }

    /**
     * Reclaim unreclaimed deleted objects.
     *
     * The whole batch is released together rather than object by object. The
     * phases, in order:
     *
     *   1. soft-delete the parts and multiparts of every object in the batch;
     *   2. read the chunk ids back from those deleted part rows;
     *   3. keep the chunks no live part references anymore;
     *   4. stamp those chunks pending_delete and mark the objects reclaimed;
     *   5. (sweep_pending_delete_chunks, every cycle) delete the chunks stamped
     *      at least config.CHUNKS_DELETE_THRESHOLD ago, and their blocks.
     *
     * Phases 1-4 are a handful of statements for the whole batch, where the
     * per-object path needed about eight per object.
     *
     * Phases 4 and 5 are split because of dedup. GetMapping can hand an existing
     * chunk to an uploader as a dedup target long before the matching part row is
     * inserted, so a chunk that looks unreferenced right now may be about to gain
     * a part. Stamping unsets dedup_key, so no new uploader can pick the chunk,
     * and the grace period plus the sweep's recheck cover the uploaders that
     * picked it just before the stamp. See MDStore#add_dup_chunks_live_check for
     * the matching guard on the upload side.
     *
     * Per storage class:
     * - STANDARD / tiering: batch mapping delete, then mark reclaimed.
     * - Incomplete glacier or deep-archive multipart upload (in-progress upload
     *   with an archive upload id): mapping/multipart cleanup, then abort the
     *   archive multipart. If abort fails, the object stays unreclaimed for retry.
     * - Remote archive with restore_status: batch mapping delete (local restore
     *   copy), then delete remote keys and mark reclaimed.
     * - Remote archive with unreclaimed transition source: batch mapping delete
     *   (local source copy), then delete remote keys and mark reclaimed.
     * - Remote archive without a local copy but with target data
     *   (archive upload id): soft-delete leftover multiparts only, then
     *   delete remote keys and mark reclaimed.
     *   Mapping cleanup must succeed before enqueue so we do not mark reclaimed
     *   while local copies may still remain.
     * @returns {Promise<{ had_work: boolean, had_errors: boolean }>}
     */
    async reclaim_deleted_objects() {
        const unreclaimed_objects = await MDStore.instance().find_unreclaimed_objects(config.OBJECT_RECLAIMER_BATCH_SIZE);
        if (!unreclaimed_objects || !unreclaimed_objects.length) {
            dbg.log0('no objects in "unreclaimed" state. nothing to do');
            return { had_work: false, had_errors: false };
        }

        let had_errors = false;
        dbg.log0('object_reclaimer: starting batch work on objects: ', unreclaimed_objects.map(o => o.key).join(', '));
        const reclaimed_objects_ids = [];
        /** objects whose local parts, multiparts and chunks all have to go @type {nb.ID[]} */
        const mapping_obj_ids = [];
        /** objects whose only local metadata is leftover multipart rows @type {nb.ID[]} */
        const multiparts_only_obj_ids = [];
        /** @type {object[]} */
        const pending_archive_aborts = [];
        /** @type {{ [bucket_id: string]: object[] }} */
        const pending_archive_deletes_by_bucket = {};

        // Sorting the objects into groups is pure in-memory work - the DB is only
        // touched afterwards, once per group.
        for (const obj of unreclaimed_objects) {
            const bucket = system_store.data.get_by_id(obj.bucket);
            const is_remote_data = deep_archive_utils.is_remote_archive_object(obj, bucket);
            const has_local_copy = Boolean(obj.restore_status) || deep_archive_utils.is_transition_source_pending_purge(obj);
            const should_delete_mappings = is_remote_data ? has_local_copy : true;
            const is_md_only_multipart_upload = Boolean(obj.target_data_info?.upload_id);
            const should_delete_md_only_multiparts = is_remote_data && !should_delete_mappings && is_md_only_multipart_upload;

            // A delete marker has no parts, multiparts or chunks of its own -
            // keep it out of the batch rather than widening every IN list with
            // ids that can never match. It is still marked reclaimed below.
            if (!obj.delete_marker) {
                if (should_delete_mappings) {
                    mapping_obj_ids.push(obj._id);
                } else if (should_delete_md_only_multiparts) {
                    multiparts_only_obj_ids.push(obj._id);
                }
            }

            if (is_remote_data) {
                if (obj.upload_started && is_md_only_multipart_upload) {
                    pending_archive_aborts.push(obj);
                } else {
                    const bucket_id = String(obj.bucket);
                    (pending_archive_deletes_by_bucket[bucket_id] ??= []).push(obj);
                }
            } else {
                reclaimed_objects_ids.push(obj._id);
            }
        }

        // Phases 1-4. These must all succeed before any archive key is deleted and
        // before anything is marked reclaimed, so a remote object is never dropped
        // while a local copy of its data may still exist. The statements are
        // set-based, so a failure here is a DB-level failure rather than something
        // one bad object caused: give up on the whole batch and retry next cycle.
        // Every step is idempotent, and the soft-deleted part rows that phase 2
        // reads survive the retry.
        try {
            await map_deleter.delete_objects_mappings(mapping_obj_ids);
            await MDStore.instance().soft_delete_multiparts_of_objects(multiparts_only_obj_ids);
        } catch (err) {
            dbg.error('object_reclaimer: failed deleting mappings for batch, will retry:', err);
            return { had_work: true, had_errors: true };
        }

        if (pending_archive_aborts.length) {
            const abort_result = await this._abort_archive_multiparts(pending_archive_aborts);
            reclaimed_objects_ids.push(...abort_result.reclaimed_ids);
            had_errors = had_errors || abort_result.had_errors;
        }

        if (Object.keys(pending_archive_deletes_by_bucket).length) {
            const archive_result = await this._delete_archived_objects(pending_archive_deletes_by_bucket);
            reclaimed_objects_ids.push(...archive_result.reclaimed_ids);
            had_errors = had_errors || archive_result.had_errors;
        }

        await MDStore.instance().update_objects_by_ids(reclaimed_objects_ids, { reclaimed: new Date() });

        return { had_work: true, had_errors };
    }

    /**
     * Phase 5: delete the chunks that have been stamped pending_delete for at
     * least config.CHUNKS_DELETE_THRESHOLD, together with their blocks.
     *
     * Runs on every cycle, including cycles where the object queue was empty,
     * because a chunk only becomes deletable once its grace period has passed.
     *
     * A stamped chunk can have gained a live part in the meantime - an upload
     * that deduped against it, or a part written just as it was being stamped.
     * Those are not deleted; they are unstamped instead, which puts them back in
     * the dedup index and keeps them out of every later sweep.
     *
     * @returns {Promise<{ had_work: boolean, had_errors: boolean }>}
     */
    async sweep_pending_delete_chunks() {
        try {
            // 5a. Oldest stamped chunks first, so a backlog drains in stamp order.
            const pending = await MDStore.instance().find_chunks_pending_delete(
                config.OBJECT_RECLAIMER_CHUNK_BATCH_SIZE);
            if (!pending.length) return { had_work: false, had_errors: false };

            const deadline = Date.now() - config.CHUNKS_DELETE_THRESHOLD;
            const ripe_chunk_ids = pending
                .filter(chunk => chunk.pending_delete.getTime() <= deadline)
                .map(chunk => chunk._id);
            // The list is ordered, so if the head is too young nothing is ripe.
            if (!ripe_chunk_ids.length) return { had_work: false, had_errors: false };

            // 5b. Recheck. The stamp was taken at least a grace period ago, and
            // the chunk may have been referenced again since.
            const unreferenced_chunk_ids = await MDStore.instance().find_parts_unreferenced_chunk_ids(ripe_chunk_ids);
            const referenced_chunk_ids = db_client.instance().obj_ids_difference(ripe_chunk_ids, unreferenced_chunk_ids);

            // 5c. Delete the still-unreferenced ones with their blocks, and give
            // the rest their dedup_key back.
            const res = await MDStore.instance().sweep_pending_delete_chunks({
                delete_chunk_ids: unreferenced_chunk_ids,
                unstamp_chunk_ids: referenced_chunk_ids,
            });
            dbg.log0('object_reclaimer: chunk sweep deleted', res.chunks, 'chunks and', res.blocks,
                'blocks, unstamped', res.unstamped, 'chunks that were referenced again');

            return { had_work: res.chunks > 0 || res.unstamped > 0, had_errors: false };
        } catch (err) {
            dbg.error('object_reclaimer: failed sweeping chunks pending delete:', err);
            return { had_work: false, had_errors: true };
        }
    }

    _can_run() {
        if (!system_store.is_finished_initial_load) {
            dbg.log0('ObjectsReclaimer: system_store did not finish initial load');
            return false;
        }

        const system = system_store.data.systems[0];
        if (!system || system_utils.system_in_maintenance(system._id)) return false;

        return true;
    }

    ////////////////////////
    // DEEP ARCHIVE UTILS //
    ////////////////////////

    /**
     * Per bucket, deletes archive keys via archive_api.
     * @param {{ [bucket_id: string]: object[] }} pending_archive_deletes_by_bucket
     * @returns {Promise<{ reclaimed_ids: object[], had_errors: boolean }>}
     */
    async _delete_archived_objects(pending_archive_deletes_by_bucket) {
        const system = system_store.data.systems[0];
        const auth_token = auth_server.make_auth_token({
            system_id: system._id,
            account_id: system.owner._id,
            role: 'admin',
        });
        const reclaimed_ids = [];
        let had_errors = false;

        await P.all(Object.entries(pending_archive_deletes_by_bucket).map(async ([bucket_id, objects]) => {
            try {
                const objects_to_delete = objects.map(obj => ({ obj_id: obj._id, key: obj.key }));
                const result = await this.client.archive.delete_archive_objects({ bucket_id, objects: objects_to_delete }, { auth_token });
                reclaimed_ids.push(...result.reclaimed_ids);
                had_errors = had_errors || result.had_errors;
            } catch (err) {
                dbg.error(`failed deleting archived objects for bucket ${bucket_id}:`, err);
                had_errors = true;
            }
        }));

        return { reclaimed_ids, had_errors };
    }

    /**
     * Abort incomplete archive MPUs. Failed aborts stay unreclaimed for retry.
     * @param {object[]} objects
     * @returns {Promise<{ reclaimed_ids: object[], had_errors: boolean }>}
     */
    async _abort_archive_multiparts(objects) {
        const system = system_store.data.systems[0];
        const auth_token = auth_server.make_auth_token({ system_id: system._id, account_id: system.owner._id, role: 'admin' });
        const reclaimed_ids = [];
        let had_errors = false;
        await P.map_with_concurrency(config.OBJECT_RECLAIMER_ABORT_CONCURRENCY, objects, async obj => {
            if (await this._abort_archive_multipart(obj, auth_token)) {
                reclaimed_ids.push(obj._id);
            } else {
                had_errors = true;
            }
        });
        return { reclaimed_ids, had_errors };
    }

    /**
     * Abort an incomplete archive MPU on the namespace resource.
     * @param {nb.ObjectMD} obj
     * @param {string} auth_token
     * @returns {Promise<boolean>} true if abort succeeded
     */
    async _abort_archive_multipart(obj, auth_token) {
        const upload_id = obj.target_data_info.upload_id;
        if (!upload_id) return true;
        try {
            await this.client.archive.abort_archive_multipart_upload({ bucket_id: obj.bucket, obj_id: obj._id, upload_id }, { auth_token });
            return true;
        } catch (err) {
            dbg.error(`object_reclaimer: failed to abort archive MPU for ${obj.key}`, { obj_id: obj._id, upload_id, storage_class: obj.storage_class }, err);
            return false;
        }
    }
}


exports.ObjectsReclaimer = ObjectsReclaimer;
